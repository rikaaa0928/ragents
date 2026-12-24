use super::{ScheduledDispatch, SqliteStore, StoreError};
use ragents_protocol::*;
use rusqlite::{params, OptionalExtension};
use std::collections::BTreeMap;

impl SqliteStore {
    fn resolve_eligible_node_in_tx(
        tx: &rusqlite::Transaction<'_>,
        session: &Session,
        required_model: Option<&str>,
    ) -> Result<Option<NodeId>, StoreError> {
        let previous_assigned = session.status.bound_node_id.clone();

        match &session.spec.scheduling {
            SchedulingMode::Pinned { node_id, .. } => {
                let Some(node) = Self::load_node_in_tx(tx, node_id)? else {
                    return Ok(None);
                };
                if !Self::node_can_run(
                    &node,
                    required_model,
                    &BTreeMap::new(),
                    &session.spec.tolerations,
                ) {
                    return Ok(None);
                }
                Ok(Some(node_id.clone()))
            }
            SchedulingMode::Floating { node_selector } => {
                if let Some(ref prev_id) = previous_assigned {
                    if let Some(prev_node) = Self::load_node_in_tx(tx, prev_id)? {
                        if Self::node_is_eligible(
                            &prev_node,
                            required_model,
                            node_selector,
                            &session.spec.tolerations,
                        ) {
                            if prev_node.status.active_runners
                                < prev_node.status.max_concurrent_runners
                            {
                                return Ok(Some(prev_id.clone()));
                            }
                            return Ok(None);
                        }
                    }
                }
                let candidates = Self::find_candidate_nodes_in_tx(
                    tx,
                    required_model,
                    node_selector,
                    &session.spec.tolerations,
                    None,
                )?;
                Ok(candidates.into_iter().next())
            }
        }
    }

    fn dispatch_activation_in_tx(
        tx: &rusqlite::Transaction<'_>,
        session: &mut Session,
        activation: &mut Activation,
        target_node_id: NodeId,
        emit_queue_event: bool,
        events_out: &mut Vec<SessionEventEnvelope>,
        dispatches: &mut Vec<ScheduledDispatch>,
    ) -> Result<(), StoreError> {
        let sess_id = SessionId::new(session.metadata.id.clone());
        let act_id = ActivationId::new(activation.metadata.id.clone());
        let previous_assigned = session.status.bound_node_id.clone();

        let mut target_node_spec = NodeSpec::default();
        if let Some(mut node) = Self::load_node_in_tx(tx, &target_node_id)? {
            target_node_spec = node.spec.clone();
            node.status.active_runners = node.status.active_runners.saturating_add(1);
            tx.execute(
                "UPDATE nodes SET status_json = ?1 WHERE node_id = ?2",
                params![
                    serde_json::to_string(&node.status)?,
                    target_node_id.as_str()
                ],
            )?;
        }
        let cluster_system_prompt = Self::load_cluster_system_prompt_in_tx(tx)?;

        let was_rescheduled_from = if session.spec.scheduling.is_floating() {
            previous_assigned.filter(|prev| prev != &target_node_id)
        } else {
            None
        };

        let input_items = activation.spec.input.clone();

        // If a prior activation was interrupted mid-tool-call without committing a FunctionCallOutput,
        // synthesize and persist the interrupted tool output batch before starting this activation.
        if let Ok(local_batches) = Self::read_local_batches_from_conn(tx, &sess_id) {
            let mut answered_calls = std::collections::HashSet::new();
            for b in &local_batches {
                for it in &b.items {
                    if let openresponses_rust::Item::FunctionCallOutput { call_id, .. } = it {
                        answered_calls.insert(call_id.clone());
                    }
                }
            }
            for it in &input_items {
                if let openresponses_rust::Item::FunctionCallOutput { call_id, .. } = it {
                    answered_calls.insert(call_id.clone());
                }
            }

            let mut unanswered = Vec::new();
            for b in &local_batches {
                for it in &b.items {
                    if let openresponses_rust::Item::FunctionCall { call_id, name, .. } = it {
                        if !answered_calls.contains(call_id) {
                            answered_calls.insert(call_id.clone());
                            unanswered.push((
                                b.activation_id.clone(),
                                b.turn_id.clone(),
                                call_id.clone(),
                                name.clone(),
                            ));
                        }
                    }
                }
            }

            for (prev_act_id, prev_turn_id, call_id, tool_name) in unanswered {
                let out_batch_seq = BatchSeq::new(session.status.batch_count);
                let first_seq = LocalItemSeq::new(session.status.local_item_count);
                let synth_items = vec![openresponses_rust::Item::FunctionCallOutput {
                    id: None,
                    status: None,
                    call_id: call_id.clone(),
                    output: openresponses_rust::FunctionOutput::Text(
                        "[Tool execution was interrupted before completion.]".to_string(),
                    ),
                }];
                let out_batch = ItemBatch {
                    session_id: sess_id.clone(),
                    batch_seq: out_batch_seq,
                    first_local_item_seq: first_seq,
                    kind: ItemBatchKind::ToolOutput,
                    activation_id: prev_act_id.clone(),
                    turn_id: prev_turn_id.clone(),
                    response_id: None,
                    view_mode_placeholder: None,
                    created_at: chrono::Utc::now(),
                    items: synth_items.clone(),
                };
                tx.execute(
                    "INSERT INTO batches (
                        session_id, batch_seq, first_local_item_seq, last_local_item_seq,
                        kind, activation_id, turn_id, response_id, created_at, payload_json
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                    params![
                        sess_id.as_str(),
                        out_batch_seq.value() as i64,
                        first_seq.value() as i64,
                        out_batch.last_local_item_seq().value() as i64,
                        "tool_output",
                        prev_act_id.as_str(),
                        prev_turn_id.as_ref().map(|t| t.as_str()),
                        Option::<String>::None,
                        out_batch.created_at.to_rfc3339(),
                        serde_json::to_string(&out_batch)?,
                    ],
                )?;
                session.status.batch_count += 1;
                session.status.local_item_count += 1;
                session.status.effective_context_item_count += 1;

                let tool_fin_ev = Self::append_event_in_tx(
                    tx,
                    &sess_id,
                    Some(prev_act_id),
                    prev_turn_id,
                    Some(out_batch_seq),
                    SessionEvent::ToolCallFinished {
                        call_id,
                        name: tool_name,
                        success: false,
                        duration_ms: 0,
                        output_batch_seq: Some(out_batch_seq),
                        view_mode_placeholder: None,
                        items: synth_items,
                    },
                )?;
                session.status.event_count = tool_fin_ev.event_seq.value() + 1;
                events_out.push(tool_fin_ev);
            }
        }

        let already_committed_input: Option<i64> = tx
            .query_row(
                "SELECT 1 FROM batches WHERE activation_id = ?1 AND kind = 'input' LIMIT 1",
                params![act_id.as_str()],
                |r| r.get(0),
            )
            .optional()?;

        if !input_items.is_empty() && already_committed_input.is_none() {
            let batch_seq = BatchSeq::new(session.status.batch_count);
            let item_count = input_items.len() as u64;
            let first_seq = LocalItemSeq::new(session.status.local_item_count);
            let batch = ItemBatch {
                session_id: sess_id.clone(),
                batch_seq,
                first_local_item_seq: first_seq,
                kind: ItemBatchKind::Input,
                activation_id: act_id.clone(),
                turn_id: None,
                response_id: None,
                view_mode_placeholder: None,
                created_at: chrono::Utc::now(),
                items: input_items.clone(),
            };

            tx.execute(
                "INSERT INTO batches (
                    session_id, batch_seq, first_local_item_seq, last_local_item_seq,
                    kind, activation_id, turn_id, response_id, created_at, payload_json
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                params![
                    sess_id.as_str(),
                    batch_seq.value() as i64,
                    first_seq.value() as i64,
                    batch.last_local_item_seq().value() as i64,
                    "input",
                    act_id.as_str(),
                    Option::<String>::None,
                    Option::<String>::None,
                    batch.created_at.to_rfc3339(),
                    serde_json::to_string(&batch)?,
                ],
            )?;
            session.status.batch_count += 1;
            session.status.local_item_count += item_count;
            session.status.effective_context_item_count += item_count;

            let submitted_ev = Self::append_event_in_tx(
                tx,
                &sess_id,
                Some(act_id.clone()),
                None,
                Some(batch_seq),
                SessionEvent::ActivationSubmitted {
                    input_batch_seq: batch_seq,
                    items: input_items,
                },
            )?;
            session.status.event_count = submitted_ev.event_seq.value() + 1;
            events_out.push(submitted_ev);
        }

        let (rt_count, pd_count) = Self::queue_counts_in_tx(tx, &sess_id)?;
        session.status.realtime_queue_count = rt_count as u32;
        session.status.pending_queue_count = pd_count as u32;

        if emit_queue_event {
            let q_ev = Self::append_event_in_tx(
                tx,
                &sess_id,
                Some(act_id.clone()),
                None,
                None,
                SessionEvent::SessionQueueUpdated {
                    realtime_count: rt_count,
                    pending_count: pd_count,
                },
            )?;
            session.status.event_count = q_ev.event_seq.value() + 1;
            events_out.push(q_ev);
        }

        let next_epoch = activation.status.lease_epoch.next();
        activation.status.lease_epoch = next_epoch;
        activation.status.phase = ActivationPhase::Scheduled;
        activation.status.assigned_node = Some(target_node_id.clone());

        session.status.active_activation_id = Some(act_id.clone());
        session.status.bound_node_id = Some(target_node_id.clone());
        let existing_ext_prompts = session
            .status
            .latest_prompt_parts
            .as_ref()
            .map(|p| p.extension_prompts.clone())
            .unwrap_or_default();
        session.status.latest_prompt_parts = Some(PromptParts {
            system_prompt: cluster_system_prompt.clone(),
            node_prompt: target_node_spec.effective_node_prompt(),
            client_prompt: session.spec.system_prompt.clone().unwrap_or_default(),
            extension_prompts: existing_ext_prompts,
        });

        let sched_event = if let Some(from_node) = was_rescheduled_from {
            SessionEvent::ActivationRescheduled {
                from_node,
                to_node: target_node_id.clone(),
                lease_epoch: next_epoch,
                reason: "Floating session scheduled onto available healthy node".to_string(),
            }
        } else {
            SessionEvent::ActivationScheduled {
                node_id: target_node_id.clone(),
                lease_epoch: next_epoch,
            }
        };

        let ev = Self::append_event_in_tx(tx, &sess_id, Some(act_id), None, None, sched_event)?;
        session.status.event_count = ev.event_seq.value() + 1;
        events_out.push(ev);

        Self::save_activation_in_tx(tx, activation)?;
        Self::save_session_in_tx(tx, session)?;

        let cluster_exts = Self::load_cluster_extensions_in_tx(tx)?;
        let effective_extensions = merge_extensions_for_activation(
            &cluster_exts,
            &target_node_spec.extra_extensions,
            &target_node_spec.extension_overrides,
            &session.spec.extensions,
            &target_node_spec.local_dev_extensions,
            &session.spec.local_dev_extensions,
        );

        dispatches.push(ScheduledDispatch {
            node_id: target_node_id,
            session: session.clone(),
            activation: activation.clone(),
            lease_epoch: next_epoch,
            cluster_system_prompt,
            node_spec: target_node_spec,
            effective_extensions,
        });

        Ok(())
    }

    /// Dual-mode Queue-Driven Scheduler:
    /// 1. Dispatches any existing internal `queued` activations (`Floating` failover, `rollover`, `resume`).
    /// 2. For idle `Open` sessions with entries in `session_queue_messages`, verifies an eligible node
    ///    is available first, then pops either ALL `realtime` entries or HEAD 1 `pending` entry into a
    ///    new `Activation` and dispatches it.
    pub(crate) fn schedule_pending_in_tx(
        tx: &rusqlite::Transaction<'_>,
        events_out: &mut Vec<SessionEventEnvelope>,
    ) -> Result<Vec<ScheduledDispatch>, StoreError> {
        let mut dispatches = Vec::new();

        // Pass 1: internal queued activations (resume, compaction rollover, floating failover)
        let queued_act_ids: Vec<(String, String)> = {
            let mut stmt = tx.prepare(
                "SELECT activation_id, session_id FROM activations
                 WHERE phase = 'queued' ORDER BY created_at ASC",
            )?;
            let rows =
                stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
            let mut list = Vec::new();
            for r in rows {
                list.push(r?);
            }
            list
        };

        for (act_id_str, sess_id_str) in queued_act_ids {
            let sess_id = SessionId::new(sess_id_str);
            let Some(mut session) = Self::load_session_in_tx(tx, &sess_id)? else {
                continue;
            };
            if session.status.active_activation_id.is_some()
                || session.status.phase != SessionPhase::Open
            {
                continue;
            }
            let act_id = ActivationId::new(act_id_str);
            let Some(mut activation) = Self::load_activation_in_tx(tx, &act_id)? else {
                continue;
            };
            if activation.status.phase != ActivationPhase::Queued {
                continue;
            }
            let required_model = activation
                .spec
                .model_override
                .as_ref()
                .map(|m| m.name.as_str())
                .or_else(|| session.spec.model.as_ref().map(|m| m.name.as_str()));
            let Some(target_node_id) =
                Self::resolve_eligible_node_in_tx(tx, &session, required_model)?
            else {
                continue;
            };

            Self::dispatch_activation_in_tx(
                tx,
                &mut session,
                &mut activation,
                target_node_id,
                false,
                events_out,
                &mut dispatches,
            )?;
        }

        // Pass 2: queue-driven scheduling from `session_queue_messages`
        let queued_sessions: Vec<String> = {
            let mut stmt = tx.prepare(
                "SELECT session_id FROM session_queue_messages
                 GROUP BY session_id
                 ORDER BY MIN(id) ASC",
            )?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            let mut list = Vec::new();
            for r in rows {
                list.push(r?);
            }
            list
        };

        for sess_id_str in queued_sessions {
            let sess_id = SessionId::new(sess_id_str);
            let Some(mut session) = Self::load_session_in_tx(tx, &sess_id)? else {
                continue;
            };
            if session.status.active_activation_id.is_some()
                || session.status.phase != SessionPhase::Open
            {
                continue;
            }

            let queue_model_override = Self::peek_next_queue_model_override_in_tx(tx, &sess_id)?;
            let required_model = queue_model_override
                .as_ref()
                .map(|m| m.name.as_str())
                .or_else(|| session.spec.model.as_ref().map(|m| m.name.as_str()));

            let Some(target_node_id) =
                Self::resolve_eligible_node_in_tx(tx, &session, required_model)?
            else {
                continue;
            };

            let Some((submission_kind, input, tool_policy, model_override)) =
                Self::pop_next_activation_unit_in_tx(tx, &sess_id)?
            else {
                continue;
            };

            let mut activation = Self::create_activation_in_tx(
                tx,
                super::CreateActivationRequest {
                    activation_id: None,
                    labels: BTreeMap::new(),
                    spec: ActivationSpec {
                        session_id: sess_id.clone(),
                        submission_kind,
                        input,
                        model_override,
                        tool_policy,
                        desired_phase: DesiredActivationPhase::Running,
                        interaction_responses: BTreeMap::new(),
                    },
                },
                events_out,
            )?;

            // Refresh session in tx after create_activation_in_tx
            session = Self::load_session_in_tx(tx, &sess_id)?.unwrap_or(session);
            Self::dispatch_activation_in_tx(
                tx,
                &mut session,
                &mut activation,
                target_node_id,
                true,
                events_out,
                &mut dispatches,
            )?;
        }

        Ok(dispatches)
    }

    pub(crate) fn node_is_eligible(
        node: &Node,
        required_model: Option<&str>,
        selector: &BTreeMap<String, String>,
        tolerations: &[Toleration],
    ) -> bool {
        if node.spec.unschedulable || node.status.phase != NodePhase::Ready {
            return false;
        }
        for (k, v) in selector {
            if node.metadata.labels.get(k) != Some(v) {
                return false;
            }
        }
        if !tolerates_all_blocking_taints(&node.spec.effective_taints(), tolerations) {
            return false;
        }
        match required_model {
            Some(model_name) => node.status.supported_models.iter().any(|m| m == model_name),
            None => node.status.default_model.is_some() || !node.status.supported_models.is_empty(),
        }
    }

    pub(crate) fn node_can_run(
        node: &Node,
        required_model: Option<&str>,
        selector: &BTreeMap<String, String>,
        tolerations: &[Toleration],
    ) -> bool {
        if !Self::node_is_eligible(node, required_model, selector, tolerations) {
            return false;
        }
        node.status.active_runners < node.status.max_concurrent_runners
    }

    pub(crate) fn find_candidate_nodes_in_tx(
        tx: &rusqlite::Transaction<'_>,
        required_model: Option<&str>,
        selector: &BTreeMap<String, String>,
        tolerations: &[Toleration],
        preferred_node: Option<&NodeId>,
    ) -> Result<Vec<NodeId>, StoreError> {
        let mut stmt = tx.prepare(
            "SELECT node_id, resource_version, spec_json, status_json FROM nodes ORDER BY node_id ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?;

        let mut matching: Vec<(NodeId, bool, usize, u32)> = Vec::new();
        for r in rows {
            let (id_str, rv, spec_json, status_json) = r?;
            let spec: NodeSpec = serde_json::from_str(&spec_json)?;
            let status: NodeStatus = serde_json::from_str(&status_json)?;
            let node_id = NodeId::new(id_str.clone());
            let mut meta = ObjectMeta::new(id_str, ResourceVersion::new(rv as u64));
            meta.labels = spec.labels.clone();
            let node = Node {
                metadata: meta,
                spec,
                status,
            };
            if Self::node_can_run(&node, required_model, selector, tolerations) {
                let is_preferred = preferred_node == Some(&node_id);
                let prefer_no_sched = untolerated_prefer_no_schedule_count(
                    &node.spec.effective_taints(),
                    tolerations,
                );
                matching.push((
                    node_id,
                    is_preferred,
                    prefer_no_sched,
                    node.status.active_runners,
                ));
            }
        }

        matching.sort_by(|a, b| {
            b.1.cmp(&a.1)
                .then_with(|| a.2.cmp(&b.2))
                .then_with(|| a.3.cmp(&b.3))
                .then_with(|| a.0.cmp(&b.0))
        });

        Ok(matching.into_iter().map(|(id, _, _, _)| id).collect())
    }
}
