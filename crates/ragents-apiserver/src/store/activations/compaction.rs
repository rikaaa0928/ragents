use crate::store::{CreateActivationRequest, ScheduledDispatch, SqliteStore, StoreError};
use chrono::Utc;
use openresponses_rust::Item;
use ragents_protocol::*;
use rusqlite::params;

impl SqliteStore {
    pub fn rollover_compacted_session(
        &self,
        req: RolloverCompactedSessionRequest,
    ) -> Result<(RolloverCompactedSessionResponse, Vec<ScheduledDispatch>), StoreError> {
        let mut events_to_publish = Vec::new();
        let dispatches;
        let response = {
            let mut conn = self.conn.lock().expect("store mutex poisoned");
            let tx = conn.transaction()?;

            let mut from_act = Self::load_activation_in_tx(&tx, &req.from_activation_id)?
                .ok_or_else(|| {
                    StoreError::NotFound(format!("activation {}", req.from_activation_id))
                })?;
            Self::verify_fencing(&from_act, req.lease_epoch)?;

            let mut from_session = Self::load_session_in_tx(&tx, &req.from_session_id)?
                .ok_or_else(|| StoreError::NotFound(format!("session {}", req.from_session_id)))?;

            let next_gen = from_session.status.compaction.generation + 1;
            let compaction_session_id =
                SessionId::new(format!("sess_compact_{}", uuid::Uuid::now_v7()));
            let continued_session_id = SessionId::generate();

            // 1. Create the intermediate CompactionWorker session (`compaction_session`)
            let compact_rv = Self::next_resource_version(&tx)?;
            let mut compact_meta = ObjectMeta::new(compaction_session_id.as_str(), compact_rv);
            compact_meta.labels = from_session.metadata.labels.clone();
            compact_meta
                .labels
                .insert("ragents.role".to_string(), "compaction_worker".to_string());

            let compact_spec = SessionSpec {
                scheduling: from_session.spec.scheduling.clone(),
                sources: vec![SessionSource {
                    kind: SessionSourceKind::SummaryOf,
                    session_id: req.from_session_id.clone(),
                    from_context_pos: ContextPos::new(0),
                    through_context_pos: req.summarized_through_pos,
                }],
                producer: Some(ProducerRef {
                    session_id: req.from_session_id.clone(),
                    activation_id: req.from_activation_id.clone(),
                    turn_id: req.turn_id.clone(),
                    call_id: None,
                    command_id: CommandId::generate(),
                }),
            };
            let compact_mut_spec = SessionMutSpec {
                desired_phase: DesiredSessionPhase::Closed,
                system_prompt: None,
                model: from_session.mut_spec.model.clone(),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: from_session.mut_spec.tolerations.clone(),
                bound_node_id: from_session.mut_spec.bound_node_id.clone(),
            };

            let mut compact_status =
                SessionStatus::initial(from_session.status.bound_node_id.clone(), 0);
            compact_status.phase = SessionPhase::Closed;
            compact_status.compaction = SessionCompactionInfo {
                role: SessionRole::CompactionWorker,
                generation: next_gen,
                compacted_from_session_id: Some(req.from_session_id.clone()),
                compaction_session_id: None,
                continued_in_session_id: Some(continued_session_id.clone()),
            };

            let scheduling_mode_str = if from_session.spec.scheduling.is_pinned() {
                "pinned"
            } else {
                "floating"
            };

            let mut compaction_session = Session {
                metadata: compact_meta,
                spec: compact_spec,
                mut_spec: compact_mut_spec,
                status: compact_status,
            };

            tx.execute(
                "INSERT INTO sessions (
                    session_id, generation, resource_version, scheduling_mode, bound_node_id,
                    created_at, updated_at, labels_json, annotations_json, spec_json, mut_spec_json, status_json
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
                params![
                    compaction_session_id.as_str(),
                    compaction_session.metadata.generation.value() as i64,
                    compaction_session.metadata.resource_version.value() as i64,
                    scheduling_mode_str,
                    compaction_session
                        .status
                        .bound_node_id
                        .as_ref()
                        .map(|n| n.as_str()),
                    compaction_session.metadata.created_at.to_rfc3339(),
                    compaction_session.metadata.updated_at.to_rfc3339(),
                    serde_json::to_string(&compaction_session.metadata.labels)?,
                    serde_json::to_string(&compaction_session.metadata.annotations)?,
                    serde_json::to_string(&compaction_session.spec)?,
                    serde_json::to_string(&compaction_session.mut_spec)?,
                    serde_json::to_string(&compaction_session.status)?,
                ],
            )?;

            tx.execute(
                "INSERT INTO session_sources (
                    child_session_id, source_order, source_kind, source_session_id,
                    from_context_pos, through_context_pos
                ) VALUES (?1, 0, 'summary_of', ?2, 0, ?3)",
                params![
                    compaction_session_id.as_str(),
                    req.from_session_id.as_str(),
                    req.summarized_through_pos.value() as i64,
                ],
            )?;

            // Record the compaction worker's synthetic activation & 2 batches (0: prompt input, 1: summary output)
            let compact_act_id = ActivationId::new(format!("act_compact_{}", uuid::Uuid::now_v7()));
            let compact_act_rv = Self::next_resource_version(&tx)?;
            let compact_act = Activation {
                metadata: ObjectMeta::new(compact_act_id.as_str(), compact_act_rv),
                spec: ActivationSpec {
                    session_id: compaction_session_id.clone(),
                    submission_kind: SubmissionKind::Normal,
                    input: vec![Item::user_message(req.compaction_prompt.clone())],
                    model_override: None,
                    tool_policy: QueueToolPolicy::default(),
                },
                mut_spec: ActivationMutSpec::default(),
                status: ActivationStatus {
                    phase: ActivationPhase::Succeeded,
                    assigned_node: from_act.status.assigned_node.clone(),
                    lease_epoch: LeaseEpoch::new(1),
                    effective_config_ref: from_act.status.effective_config_ref.clone(),
                    effective_permission_ref: from_act.status.effective_permission_ref.clone(),
                    pending_interactions: vec![],
                    usage: req.compaction_usage.clone(),
                    error: None,
                    started_at: Some(Utc::now()),
                    finished_at: Some(Utc::now()),
                },
            };
            tx.execute(
                "INSERT INTO activations (
                    activation_id, session_id, generation, resource_version, phase,
                    assigned_node, lease_epoch, created_at, updated_at,
                    labels_json, annotations_json, spec_json, mut_spec_json, status_json
                ) VALUES (?1, ?2, ?3, ?4, 'succeeded', ?5, 1, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
                params![
                    compact_act_id.as_str(),
                    compaction_session_id.as_str(),
                    compact_act.metadata.generation.value() as i64,
                    compact_act.metadata.resource_version.value() as i64,
                    compact_act
                        .status
                        .assigned_node
                        .as_ref()
                        .map(|n| n.as_str()),
                    compact_act.metadata.created_at.to_rfc3339(),
                    compact_act.metadata.updated_at.to_rfc3339(),
                    serde_json::to_string(&compact_act.metadata.labels)?,
                    serde_json::to_string(&compact_act.metadata.annotations)?,
                    serde_json::to_string(&compact_act.spec)?,
                    serde_json::to_string(&compact_act.mut_spec)?,
                    serde_json::to_string(&compact_act.status)?,
                ],
            )?;

            // Note: compaction_session has spec.sources = [], so its local_batches are its effective_items:
            // pos 0 = Input prompt, pos 1 = Summary output!
            compaction_session.spec.sources.clear();
            let compact_batch_0 = ItemBatch {
                session_id: compaction_session_id.clone(),
                batch_seq: BatchSeq::new(0),
                first_local_item_seq: LocalItemSeq::new(0),
                kind: ItemBatchKind::Input,
                activation_id: compact_act_id.clone(),
                turn_id: None,
                response_id: None,
                view_mode_placeholder: None,
                created_at: Utc::now(),
                items: vec![Item::user_message(req.compaction_prompt)],
            };
            let compact_batch_1 = ItemBatch {
                session_id: compaction_session_id.clone(),
                batch_seq: BatchSeq::new(1),
                first_local_item_seq: LocalItemSeq::new(1),
                kind: ItemBatchKind::ModelOutput,
                activation_id: compact_act_id.clone(),
                turn_id: None,
                response_id: None,
                view_mode_placeholder: None,
                created_at: Utc::now(),
                items: vec![Item::assistant_message(req.summary_text)],
            };
            for (b_seq, kind_str, b) in [
                (0i64, "input", &compact_batch_0),
                (1i64, "model_output", &compact_batch_1),
            ] {
                tx.execute(
                    "INSERT INTO batches (
                        session_id, batch_seq, first_local_item_seq, last_local_item_seq,
                        kind, activation_id, turn_id, response_id, created_at, payload_json
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, NULL, NULL, ?7, ?8)",
                    params![
                        compaction_session_id.as_str(),
                        b_seq,
                        b_seq,
                        b_seq,
                        kind_str,
                        compact_act_id.as_str(),
                        b.created_at.to_rfc3339(),
                        serde_json::to_string(b)?,
                    ],
                )?;
            }
            compaction_session.status.batch_count = 2;
            compaction_session.status.local_item_count = 2;
            compaction_session.status.effective_context_item_count = 2;
            Self::save_session_in_tx(&tx, &mut compaction_session)?;

            // 2. Create the new continuation working session (`continued_session`)
            let mut continued_sources = vec![SessionSource {
                kind: SessionSourceKind::SummaryOf,
                session_id: compaction_session_id.clone(),
                from_context_pos: ContextPos::new(1),
                through_context_pos: ContextPos::new(1),
            }];
            let mut inherited_count = 1u64;
            if let (Some(k_from), Some(k_through)) = (req.kept_from_pos, req.kept_through_pos) {
                if k_from.value() <= k_through.value() {
                    continued_sources.push(SessionSource {
                        kind: SessionSourceKind::ContinuedFrom,
                        session_id: req.from_session_id.clone(),
                        from_context_pos: k_from,
                        through_context_pos: k_through,
                    });
                    inherited_count += k_through.value() - k_from.value() + 1;
                }
            }

            let cont_rv = Self::next_resource_version(&tx)?;
            let mut cont_meta = ObjectMeta::new(continued_session_id.as_str(), cont_rv);
            cont_meta.labels = from_session.metadata.labels.clone();
            cont_meta.annotations = from_session.metadata.annotations.clone();
            let cont_spec = SessionSpec {
                scheduling: from_session.spec.scheduling.clone(),
                sources: continued_sources,
                producer: Some(ProducerRef {
                    session_id: req.from_session_id.clone(),
                    activation_id: req.from_activation_id.clone(),
                    turn_id: req.turn_id.clone(),
                    call_id: None,
                    command_id: CommandId::generate(),
                }),
            };
            let cont_mut_spec = SessionMutSpec {
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: from_session.mut_spec.system_prompt.clone(),
                model: from_session.mut_spec.model.clone(),
                extensions: from_session.mut_spec.extensions.clone(),
                permissions: from_session.mut_spec.permissions.clone(),
                extra_tmp_dirs: from_session.mut_spec.extra_tmp_dirs.clone(),
                tolerations: from_session.mut_spec.tolerations.clone(),
                bound_node_id: from_session.mut_spec.bound_node_id.clone(),
            };
            let mut cont_status =
                SessionStatus::initial(from_session.status.bound_node_id.clone(), inherited_count);
            cont_status.compaction = SessionCompactionInfo {
                role: SessionRole::Working,
                generation: next_gen,
                compacted_from_session_id: Some(req.from_session_id.clone()),
                compaction_session_id: Some(compaction_session_id.clone()),
                continued_in_session_id: None,
            };

            let mut continued_session = Session {
                metadata: cont_meta,
                spec: cont_spec,
                mut_spec: cont_mut_spec,
                status: cont_status,
            };
            Self::prune_session_permissions_in_tx(&tx, &mut continued_session, None)?;

            tx.execute(
                "INSERT INTO sessions (
                    session_id, generation, resource_version, scheduling_mode, bound_node_id,
                    created_at, updated_at, labels_json, annotations_json, spec_json, mut_spec_json, status_json
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
                params![
                    continued_session_id.as_str(),
                    continued_session.metadata.generation.value() as i64,
                    continued_session.metadata.resource_version.value() as i64,
                    scheduling_mode_str,
                    continued_session
                        .status
                        .bound_node_id
                        .as_ref()
                        .map(|n| n.as_str()),
                    continued_session.metadata.created_at.to_rfc3339(),
                    continued_session.metadata.updated_at.to_rfc3339(),
                    serde_json::to_string(&continued_session.metadata.labels)?,
                    serde_json::to_string(&continued_session.metadata.annotations)?,
                    serde_json::to_string(&continued_session.spec)?,
                    serde_json::to_string(&continued_session.mut_spec)?,
                    serde_json::to_string(&continued_session.status)?,
                ],
            )?;

            for (order, src) in continued_session.spec.sources.iter().enumerate() {
                let kind_str = match src.kind {
                    SessionSourceKind::ForkedFrom => "forked_from",
                    SessionSourceKind::DerivedFrom => "derived_from",
                    SessionSourceKind::SummaryOf => "summary_of",
                    SessionSourceKind::ContinuedFrom => "continued_from",
                };
                tx.execute(
                    "INSERT INTO session_sources (
                        child_session_id, source_order, source_kind, source_session_id,
                        from_context_pos, through_context_pos
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![
                        continued_session_id.as_str(),
                        order as i64,
                        kind_str,
                        src.session_id.as_str(),
                        src.from_context_pos.value() as i64,
                        src.through_context_pos.value() as i64,
                    ],
                )?;
            }

            let cont_created_ev = Self::append_event_in_tx(
                &tx,
                &continued_session_id,
                None,
                None,
                None,
                SessionEvent::SessionCreated,
            )?;
            continued_session.status.event_count = cont_created_ev.event_seq.value() + 1;
            Self::save_session_in_tx(&tx, &mut continued_session)?;
            events_to_publish.push(cont_created_ev);

            // Migrate any unconsumed queue messages (realtime + pending) from `from_session` to `continued_session`
            tx.execute(
                "UPDATE session_queue_messages SET session_id = ?1 WHERE session_id = ?2",
                params![continued_session_id.as_str(), req.from_session_id.as_str()],
            )?;
            let (rt_moved, pd_moved) = Self::queue_counts_in_tx(&tx, &continued_session_id)?;

            // 3. Complete `from_activation` and close `from_session`, linking it to `compaction_session` & `continued_session`
            if let Some(ref node_id) = from_act.status.assigned_node {
                if let Some(mut node) = Self::load_node_in_tx(&tx, node_id)? {
                    node.status.active_runners = node.status.active_runners.saturating_sub(1);
                    tx.execute(
                        "UPDATE nodes SET status_json = ?1 WHERE node_id = ?2",
                        params![serde_json::to_string(&node.status)?, node_id.as_str()],
                    )?;
                }
            }
            from_act.status.phase = ActivationPhase::Succeeded;
            from_act.status.finished_at = Some(Utc::now());
            from_act.status.usage = req.compaction_usage;
            Self::save_activation_in_tx(&tx, &mut from_act)?;

            from_session.status.active_activation_id = None;
            from_session.status.realtime_queue_count = 0;
            from_session.status.pending_queue_count = 0;
            from_session.mut_spec.desired_phase = DesiredSessionPhase::Closed;
            from_session.status.phase = SessionPhase::Closed;
            from_session.status.compaction.compaction_session_id =
                Some(compaction_session_id.clone());
            from_session.status.compaction.continued_in_session_id =
                Some(continued_session_id.clone());

            // 4. Create the continuation Activation on `continued_session` preserving the active activation's tool_policy
            let cont_act = Self::create_activation_in_tx(
                &tx,
                CreateActivationRequest {
                    activation_id: None,
                    metadata: CreateMetadata::default(),
                    spec: ActivationSpec {
                        session_id: continued_session_id.clone(),
                        submission_kind: SubmissionKind::Continuation,
                        input: vec![],
                        model_override: from_act.spec.model_override.clone(),
                        tool_policy: from_act.spec.tool_policy.clone(),
                    },
                    mut_spec: ActivationMutSpec::default(),
                },
                &mut events_to_publish,
            )?;
            let cont_act_id = ActivationId::new(cont_act.metadata.id.clone());
            if let Some(mut cont_sess_reload) =
                Self::load_session_in_tx(&tx, &continued_session_id)?
            {
                cont_sess_reload.status.realtime_queue_count = rt_moved as u32;
                cont_sess_reload.status.pending_queue_count = pd_moved as u32;
                Self::save_session_in_tx(&tx, &mut cont_sess_reload)?;
            }

            // Migrate any unscheduled `queued` activations from `from_session` to `continued_session`
            let queued_from_acts: Vec<String> = {
                let mut stmt = tx.prepare(
                    "SELECT activation_id FROM activations WHERE session_id = ?1 AND phase = 'queued' ORDER BY created_at ASC",
                )?;
                let rows = stmt.query_map(params![req.from_session_id.as_str()], |r| {
                    r.get::<_, String>(0)
                })?;
                let mut ids = Vec::new();
                for r in rows {
                    ids.push(r?);
                }
                ids
            };
            if !queued_from_acts.is_empty() {
                for q_act_id_str in queued_from_acts {
                    let q_act_id = ActivationId::new(q_act_id_str);
                    if let Some(mut q_act) = Self::load_activation_in_tx(&tx, &q_act_id)? {
                        q_act.spec.session_id = continued_session_id.clone();
                        tx.execute(
                            "UPDATE activations SET session_id = ?1, spec_json = ?2 WHERE activation_id = ?3",
                            params![
                                continued_session_id.as_str(),
                                serde_json::to_string(&q_act.spec)?,
                                q_act_id.as_str(),
                            ],
                        )?;
                    }
                }
            }

            let compacted_ev = Self::append_event_in_tx(
                &tx,
                &req.from_session_id,
                Some(req.from_activation_id.clone()),
                req.turn_id,
                None,
                SessionEvent::SessionCompacted {
                    from_session_id: req.from_session_id.clone(),
                    compaction_session_id: compaction_session_id.clone(),
                    continued_session_id: continued_session_id.clone(),
                    continued_activation_id: cont_act_id.clone(),
                    compaction_generation: next_gen,
                    summarized_through_pos: req.summarized_through_pos,
                    kept_from_pos: req.kept_from_pos,
                    kept_through_pos: req.kept_through_pos,
                    tokens_before: req.tokens_before,
                },
            )?;
            from_session.status.event_count = compacted_ev.event_seq.value() + 1;
            Self::save_session_in_tx(&tx, &mut from_session)?;
            events_to_publish.push(compacted_ev);

            tx.execute(
                "INSERT INTO session_compactions (
                    from_session_id, compaction_session_id, continued_session_id,
                    compaction_generation, summarized_through_pos, kept_from_pos,
                    kept_through_pos, tokens_before, created_at
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    req.from_session_id.as_str(),
                    compaction_session_id.as_str(),
                    continued_session_id.as_str(),
                    next_gen as i64,
                    req.summarized_through_pos.value() as i64,
                    req.kept_from_pos.map(|p| p.value() as i64),
                    req.kept_through_pos.map(|p| p.value() as i64),
                    req.tokens_before as i64,
                    Utc::now().to_rfc3339(),
                ],
            )?;

            dispatches = Self::schedule_pending_in_tx(&tx, &mut events_to_publish)?;
            continued_session = Self::load_session_in_tx(&tx, &continued_session_id)?.unwrap();
            let updated_cont_act =
                Self::load_activation_in_tx(&tx, &cont_act_id)?.unwrap_or(cont_act);
            tx.commit()?;

            RolloverCompactedSessionResponse {
                from_session,
                compaction_session,
                continued_session,
                continued_activation: updated_cont_act,
            }
        };

        self.publish_events(events_to_publish);
        self.publish_dispatches(dispatches.clone());
        Ok((response, dispatches))
    }
}
