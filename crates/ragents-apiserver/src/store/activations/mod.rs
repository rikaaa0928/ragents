mod compaction;
mod lifecycle;

use super::{CreateActivationRequest, ScheduledDispatch, SqliteStore, StoreError};
use chrono::Utc;
use openresponses_rust::Item;
use ragents_protocol::*;
use rusqlite::params;

impl SqliteStore {
    pub(crate) fn create_activation_in_tx(
        tx: &rusqlite::Transaction<'_>,
        mut req: CreateActivationRequest,
        _events_out: &mut Vec<SessionEventEnvelope>,
    ) -> Result<Activation, StoreError> {
        let mut session_id = req.spec.session_id.clone();
        let mut session = Self::load_session_in_tx(tx, &session_id)?
            .ok_or_else(|| StoreError::NotFound(format!("session {session_id}")))?;

        // If `session` was compacted into a continuation session chain, automatically follow to the active head session
        let mut follow_hops = 0usize;
        while session.status.phase == SessionPhase::Closed {
            if let Some(ref next_sid) = session.status.compaction.continued_in_session_id {
                if follow_hops >= 32 {
                    break;
                }
                follow_hops += 1;
                let next_sess = Self::load_session_in_tx(tx, next_sid)?
                    .ok_or_else(|| StoreError::NotFound(format!("session {next_sid}")))?;
                session_id = next_sid.clone();
                req.spec.session_id = session_id.clone();
                session = next_sess;
            } else {
                break;
            }
        }

        if session.status.phase != SessionPhase::Open {
            return Err(StoreError::Conflict(format!(
                "session {session_id} is not open (phase: {:?})",
                session.status.phase
            )));
        }

        if let Some(ref model_override) = req.spec.model_override {
            model_override.validate()?;
            if let SchedulingMode::Pinned { ref node_id, .. } = session.spec.scheduling {
                if let Some(node) = Self::load_node_in_tx(tx, node_id)? {
                    if !node.status.supported_models.contains(&model_override.name) {
                        return Err(StoreError::UnsupportedModelOnNode {
                            node_id: node_id.to_string(),
                            model: model_override.name.clone(),
                            supported: node.status.supported_models,
                        });
                    }
                }
            }
        }

        let activation_id = req.activation_id.unwrap_or_else(ActivationId::generate);
        let rv = Self::next_resource_version(tx)?;
        let mut meta = ObjectMeta::new(activation_id.as_str(), rv);
        meta.labels = req.metadata.labels;
        meta.annotations = req.metadata.annotations;

        let status = ActivationStatus::initial_queued();
        let activation = Activation {
            metadata: meta,
            spec: req.spec,
            mut_spec: req.mut_spec,
            status,
        };

        tx.execute(
            "INSERT INTO activations (
                activation_id, session_id, generation, resource_version, phase,
                assigned_node, lease_epoch, created_at, updated_at,
                labels_json, annotations_json, spec_json, mut_spec_json, status_json
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
            params![
                activation_id.as_str(),
                session_id.as_str(),
                activation.metadata.generation.value() as i64,
                activation.metadata.resource_version.value() as i64,
                "queued",
                Option::<String>::None,
                0i64,
                activation.metadata.created_at.to_rfc3339(),
                activation.metadata.updated_at.to_rfc3339(),
                serde_json::to_string(&activation.metadata.labels)?,
                serde_json::to_string(&activation.metadata.annotations)?,
                serde_json::to_string(&activation.spec)?,
                serde_json::to_string(&activation.mut_spec)?,
                serde_json::to_string(&activation.status)?,
            ],
        )?;

        Ok(activation)
    }

    pub fn accept_activation(
        &self,
        session_id: &SessionId,
        activation_id: &ActivationId,
        lease_epoch: LeaseEpoch,
        effective_config: ConfigRevision,
        effective_permission: PermissionSnapshot,
    ) -> Result<Activation, StoreError> {
        let mut events_to_publish = Vec::new();
        let activation = {
            let mut conn = self.conn.lock().expect("store mutex poisoned");
            let tx = conn.transaction()?;

            let mut act = Self::load_activation_in_tx(&tx, activation_id)?
                .ok_or_else(|| StoreError::NotFound(format!("activation {activation_id}")))?;
            Self::verify_fencing(&act, lease_epoch)?;

            let mut session = Self::load_session_in_tx(&tx, session_id)?
                .ok_or_else(|| StoreError::NotFound(format!("session {session_id}")))?;

            let node_id = act
                .status
                .assigned_node
                .clone()
                .unwrap_or_else(|| NodeId::new("unknown"));

            let is_initial_accept = act.status.phase == ActivationPhase::Scheduled;
            if is_initial_accept {
                act.status.phase = ActivationPhase::Running;
                act.status.started_at = Some(Utc::now());
            }
            act.status.effective_config_ref = Some(effective_config.config_ref.clone());
            act.status.effective_permission_ref =
                Some(effective_permission.permission_snapshot_ref.clone());
            session.status.latest_prompt_parts = Some(effective_config.prompt_parts.clone());
            session.status.effective_tools = effective_config.effective_tools.clone();

            if is_initial_accept {
                let ev = Self::append_event_in_tx(
                    &tx,
                    session_id,
                    Some(activation_id.clone()),
                    None,
                    None,
                    SessionEvent::ActivationStarted {
                        node_id,
                        config_ref: effective_config.config_ref,
                        permission_snapshot_ref: effective_permission.permission_snapshot_ref,
                    },
                )?;
                session.status.event_count = ev.event_seq.value() + 1;
                events_to_publish.push(ev);
            }

            Self::save_activation_in_tx(&tx, &mut act)?;
            Self::save_session_in_tx(&tx, &mut session)?;
            tx.commit()?;
            act
        };

        self.publish_events(events_to_publish);
        Ok(activation)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn commit_batch(
        &self,
        session_id: &SessionId,
        activation_id: &ActivationId,
        lease_epoch: LeaseEpoch,
        kind: ItemBatchKind,
        turn_id: Option<TurnId>,
        response_id: Option<String>,
        items: Vec<Item>,
        companion: BatchCompanionEvent,
    ) -> Result<(BatchSeq, ResourceVersion), StoreError> {
        let (b_seq, rv, _) = self.commit_batch_with_drain(
            session_id,
            activation_id,
            lease_epoch,
            kind,
            turn_id,
            response_id,
            items,
            companion,
            false,
        )?;
        Ok((b_seq, rv))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn commit_batch_with_drain(
        &self,
        session_id: &SessionId,
        activation_id: &ActivationId,
        lease_epoch: LeaseEpoch,
        kind: ItemBatchKind,
        turn_id: Option<TurnId>,
        response_id: Option<String>,
        items: Vec<Item>,
        companion: BatchCompanionEvent,
        drain_realtime: bool,
    ) -> Result<(BatchSeq, ResourceVersion, DrainedRealtimeBatch), StoreError> {
        let mut events_to_publish = Vec::new();
        let (batch_seq, rv, drained_batch) = {
            let mut conn = self.conn.lock().expect("store mutex poisoned");
            let tx = conn.transaction()?;

            let act = Self::load_activation_in_tx(&tx, activation_id)?
                .ok_or_else(|| StoreError::NotFound(format!("activation {activation_id}")))?;
            Self::verify_fencing(&act, lease_epoch)?;

            let mut session = Self::load_session_in_tx(&tx, session_id)?
                .ok_or_else(|| StoreError::NotFound(format!("session {session_id}")))?;

            let batch_view_placeholder = match &companion {
                BatchCompanionEvent::ToolCallFinished {
                    view_mode_placeholder,
                    ..
                } => view_mode_placeholder.clone(),
                _ => None,
            };

            let anchor_item_count = session.status.effective_context_item_count as usize;
            let committed_items = items.clone();
            let appended_batch_seq = if !items.is_empty() {
                let b_seq = BatchSeq::new(session.status.batch_count);
                let first_seq = LocalItemSeq::new(session.status.local_item_count);
                let item_count = items.len() as u64;
                let batch = ItemBatch {
                    session_id: session_id.clone(),
                    batch_seq: b_seq,
                    first_local_item_seq: first_seq,
                    kind,
                    activation_id: activation_id.clone(),
                    turn_id: turn_id.clone(),
                    response_id: response_id.clone(),
                    view_mode_placeholder: batch_view_placeholder,
                    created_at: Utc::now(),
                    items,
                };
                let kind_str = match kind {
                    ItemBatchKind::Input => "input",
                    ItemBatchKind::ModelOutput => "model_output",
                    ItemBatchKind::ToolOutput => "tool_output",
                };
                tx.execute(
                    "INSERT INTO batches (
                        session_id, batch_seq, first_local_item_seq, last_local_item_seq,
                        kind, activation_id, turn_id, response_id, created_at, payload_json
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                    params![
                        session_id.as_str(),
                        b_seq.value() as i64,
                        first_seq.value() as i64,
                        batch.last_local_item_seq().value() as i64,
                        kind_str,
                        activation_id.as_str(),
                        turn_id.as_ref().map(|t| t.as_str()),
                        response_id.as_deref(),
                        batch.created_at.to_rfc3339(),
                        serde_json::to_string(&batch)?,
                    ],
                )?;
                session.status.batch_count += 1;
                session.status.local_item_count += item_count;
                session.status.effective_context_item_count += item_count;
                Some(b_seq)
            } else {
                None
            };

            let session_event = match companion {
                BatchCompanionEvent::InputSubmitted => SessionEvent::ActivationSubmitted {
                    input_batch_seq: appended_batch_seq.unwrap_or(BatchSeq::new(0)),
                    items: committed_items,
                },
                BatchCompanionEvent::TurnCompleted {
                    response_id: resp_id,
                    usage,
                    duration_ms,
                } => {
                    if let Some(ref u) = usage {
                        session.status.latest_usage = Some(SessionUsageAnchor {
                            input_tokens: u.input_tokens.max(0) as u64,
                            output_tokens: u.output_tokens.max(0) as u64,
                            total_tokens: u.total_tokens.max(0) as u64,
                            anchor_item_count,
                        });
                    }
                    SessionEvent::TurnCompleted {
                        response_id: resp_id,
                        appended_batch_seq,
                        usage,
                        duration_ms,
                        items: committed_items,
                    }
                }
                BatchCompanionEvent::ToolCallFinished {
                    call_id,
                    name,
                    success,
                    duration_ms,
                    view_mode_placeholder,
                } => SessionEvent::ToolCallFinished {
                    call_id,
                    name,
                    success,
                    duration_ms,
                    output_batch_seq: appended_batch_seq,
                    view_mode_placeholder,
                    items: committed_items,
                },
            };

            let ev = Self::append_event_in_tx(
                &tx,
                session_id,
                Some(activation_id.clone()),
                turn_id,
                appended_batch_seq,
                session_event,
            )?;
            let committed_rv = ev.resource_version;
            session.status.event_count = ev.event_seq.value() + 1;
            events_to_publish.push(ev);

            let drained = if drain_realtime {
                let (d_batch, _) = Self::drain_realtime_messages_in_tx(
                    &tx,
                    session_id,
                    activation_id,
                    None,
                    &mut session,
                    &mut events_to_publish,
                )?;
                d_batch
            } else {
                DrainedRealtimeBatch::default()
            };

            Self::save_session_in_tx(&tx, &mut session)?;
            tx.commit()?;
            (
                appended_batch_seq.unwrap_or(BatchSeq::new(0)),
                committed_rv,
                drained,
            )
        };

        self.publish_events(events_to_publish);
        Ok((batch_seq, rv, drained_batch))
    }

    #[allow(clippy::type_complexity)]
    pub fn begin_turn(
        &self,
        session_id: &SessionId,
        activation_id: &ActivationId,
        lease_epoch: LeaseEpoch,
        turn_id: TurnId,
        include_context: bool,
    ) -> Result<
        (
            DrainedRealtimeBatch,
            Option<Vec<Item>>,
            Option<SessionUsageAnchor>,
        ),
        StoreError,
    > {
        let mut events_to_publish = Vec::new();
        let (drained_batch, effective_items, latest_usage) = {
            let mut conn = self.conn.lock().expect("store mutex poisoned");
            let tx = conn.transaction()?;

            let act = Self::load_activation_in_tx(&tx, activation_id)?
                .ok_or_else(|| StoreError::NotFound(format!("activation {activation_id}")))?;
            Self::verify_fencing(&act, lease_epoch)?;

            let mut session = Self::load_session_in_tx(&tx, session_id)?
                .ok_or_else(|| StoreError::NotFound(format!("session {session_id}")))?;

            let (drained, _) = Self::drain_realtime_messages_in_tx(
                &tx,
                session_id,
                activation_id,
                Some(turn_id.clone()),
                &mut session,
                &mut events_to_publish,
            )?;

            let ev = Self::append_event_in_tx(
                &tx,
                session_id,
                Some(activation_id.clone()),
                Some(turn_id),
                None,
                SessionEvent::TurnStarted,
            )?;
            session.status.event_count = ev.event_seq.value() + 1;
            events_to_publish.push(ev);

            Self::save_session_in_tx(&tx, &mut session)?;

            let latest_usage = session.status.latest_usage.clone();
            let effective = if include_context {
                Some(Self::resolve_effective_items_from_conn(&tx, session_id)?)
            } else {
                None
            };

            tx.commit()?;
            (drained, effective, latest_usage)
        };

        self.publish_events(events_to_publish);
        Ok((drained_batch, effective_items, latest_usage))
    }

    pub fn emit_daemon_event(
        &self,
        session_id: &SessionId,
        activation_id: &ActivationId,
        lease_epoch: LeaseEpoch,
        turn_id: Option<TurnId>,
        event: SessionEvent,
    ) -> Result<SessionEventEnvelope, StoreError> {
        if event.is_ephemeral_stream_delta() {
            let envelope = SessionEventEnvelope {
                resource_version: ResourceVersion::new(0),
                event_seq: EventSeq::new(0),
                event_id: EventId::generate(),
                session_id: session_id.clone(),
                activation_id: Some(activation_id.clone()),
                turn_id,
                created_at: Utc::now(),
                event,
            };
            self.publish_events(vec![envelope.clone()]);
            return Ok(envelope);
        }

        let mut events_to_publish = Vec::new();
        let envelope = {
            let mut conn = self.conn.lock().expect("store mutex poisoned");
            let tx = conn.transaction()?;

            let mut act = Self::load_activation_in_tx(&tx, activation_id)?
                .ok_or_else(|| StoreError::NotFound(format!("activation {activation_id}")))?;
            Self::verify_fencing(&act, lease_epoch)?;

            let mut session = Self::load_session_in_tx(&tx, session_id)?
                .ok_or_else(|| StoreError::NotFound(format!("session {session_id}")))?;

            if let SessionEvent::PermissionRequested { ref request } = event {
                act.status.phase = ActivationPhase::WaitingForInteraction;
                act.status.pending_interactions.push(request.clone());
                Self::save_activation_in_tx(&tx, &mut act)?;
            }

            let ev = Self::append_event_in_tx(
                &tx,
                session_id,
                Some(activation_id.clone()),
                turn_id,
                None,
                event,
            )?;
            session.status.event_count = ev.event_seq.value() + 1;
            Self::save_session_in_tx(&tx, &mut session)?;
            events_to_publish.push(ev.clone());
            tx.commit()?;
            ev
        };

        self.publish_events(events_to_publish);
        Ok(envelope)
    }

    pub fn complete_activation(
        &self,
        session_id: &SessionId,
        activation_id: &ActivationId,
        lease_epoch: LeaseEpoch,
        turn_id: Option<TurnId>,
        outcome: ActivationTerminalOutcome,
    ) -> Result<(Activation, Vec<ScheduledDispatch>), StoreError> {
        let mut events_to_publish = Vec::new();
        let dispatches;
        let activation = {
            let mut conn = self.conn.lock().expect("store mutex poisoned");
            let tx = conn.transaction()?;

            let mut act = Self::load_activation_in_tx(&tx, activation_id)?
                .ok_or_else(|| StoreError::NotFound(format!("activation {activation_id}")))?;
            Self::verify_fencing(&act, lease_epoch)?;

            let mut session = Self::load_session_in_tx(&tx, session_id)?
                .ok_or_else(|| StoreError::NotFound(format!("session {session_id}")))?;

            if let Some(ref node_id) = act.status.assigned_node {
                if let Some(mut node) = Self::load_node_in_tx(&tx, node_id)? {
                    node.status.active_runners = node.status.active_runners.saturating_sub(1);
                    tx.execute(
                        "UPDATE nodes SET status_json = ?1 WHERE node_id = ?2",
                        params![serde_json::to_string(&node.status)?, node_id.as_str()],
                    )?;
                }
            }

            act.status.finished_at = Some(Utc::now());
            act.status.pending_interactions.clear();

            let terminal_event = match outcome {
                ActivationTerminalOutcome::Succeeded { usage } => {
                    act.status.phase = ActivationPhase::Succeeded;
                    act.status.usage = usage.clone();
                    SessionEvent::ActivationCompleted { usage }
                }
                ActivationTerminalOutcome::Failed { error } => {
                    act.status.phase = ActivationPhase::Failed;
                    act.status.error = Some(error.clone());
                    session.status.last_error = Some(error.clone());
                    SessionEvent::ActivationFailed { error }
                }
                ActivationTerminalOutcome::Cancelled => {
                    act.status.phase = ActivationPhase::Cancelled;
                    SessionEvent::ActivationCancelled
                }
            };

            if session.status.active_activation_id.as_ref() == Some(activation_id) {
                session.status.active_activation_id = None;
            }

            let ev = Self::append_event_in_tx(
                &tx,
                session_id,
                Some(activation_id.clone()),
                turn_id,
                None,
                terminal_event,
            )?;
            session.status.event_count = ev.event_seq.value() + 1;
            events_to_publish.push(ev);

            Self::save_activation_in_tx(&tx, &mut act)?;
            Self::save_session_in_tx(&tx, &mut session)?;

            dispatches = Self::schedule_pending_in_tx(&tx, &mut events_to_publish)?;
            tx.commit()?;
            act
        };

        self.publish_events(events_to_publish);
        self.publish_dispatches(dispatches.clone());
        Ok((activation, dispatches))
    }
}
