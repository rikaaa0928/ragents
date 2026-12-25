use crate::store::{
    CreateActivationRequest, PatchActivationOutcome, ReconcileNotice, ScheduledDispatch,
    SqliteStore, StoreError,
};
use chrono::{DateTime, Utc};
use ragents_protocol::*;
use rusqlite::{params, OptionalExtension};

impl SqliteStore {
    pub fn patch_activation(
        &self,
        activation_id: &ActivationId,
        patch: PatchActivationRequest,
    ) -> Result<PatchActivationOutcome, StoreError> {
        let mut events_to_publish = Vec::new();
        let outcome = {
            let mut conn = self.conn.lock().expect("store mutex poisoned");
            let tx = conn.transaction()?;

            let mut act = Self::load_activation_in_tx(&tx, activation_id)?
                .ok_or_else(|| StoreError::NotFound(format!("activation {activation_id}")))?;
            let sess_id = act.spec.session_id.clone();
            let mut session = Self::load_session_in_tx(&tx, &sess_id)?
                .ok_or_else(|| StoreError::NotFound(format!("session {sess_id}")))?;

            if let Some(meta_patch) = patch.metadata {
                act.metadata.apply_patch(meta_patch);
            }

            let mut should_notify_daemon = false;
            let mut desired_phase_patch = None;

            if let Some(ms_patch) = patch.mut_spec {
                desired_phase_patch = ms_patch.desired_phase;
                for (req_id, mut res_spec) in ms_patch.interaction_responses {
                    if let Some(pending_req) = act
                        .status
                        .pending_interactions
                        .iter()
                        .find(|p| p.id == req_id)
                        .cloned()
                    {
                        if pending_req.extension_id.as_deref() == Some("permissions")
                            && res_spec.decision == PermissionDecision::AllowOnce
                        {
                            return Err(StoreError::Validation(
                                ProtocolValidationError::DisallowedPermissionDecision(
                                    "allow_once is only allowed for passively triggered operations, not explicit request_permission".to_string(),
                                ),
                            ));
                        }
                        res_spec.message = res_spec
                            .message
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string);
                        act.status.pending_interactions.retain(|p| p.id != req_id);
                        act.mut_spec
                            .interaction_responses
                            .insert(req_id.clone(), res_spec.clone());

                        let effective_cap = pending_req
                            .capability
                            .with_override_path(res_spec.override_path.as_deref());
                        let target_node_id = act
                            .status
                            .assigned_node
                            .clone()
                            .or_else(|| session.status.bound_node_id.clone());

                        match res_spec.decision {
                            PermissionDecision::AllowSession => {
                                session
                                    .mut_spec
                                    .permissions
                                    .grant_capability(&effective_cap);
                                let preloaded = match target_node_id.as_ref() {
                                    Some(nid) => Self::load_node_in_tx(&tx, nid)?,
                                    None => None,
                                };
                                Self::prune_session_permissions_in_tx(
                                    &tx,
                                    &mut session,
                                    preloaded.as_ref(),
                                )?;
                            }
                            PermissionDecision::AllowWorkspace => {
                                match (
                                    &session.spec.scheduling,
                                    target_node_id.as_ref().and_then(|nid| {
                                        Self::load_node_in_tx(&tx, nid).ok().flatten()
                                    }),
                                ) {
                                    (
                                        SchedulingMode::Pinned { workspace_path, .. },
                                        Some(mut node),
                                    ) => {
                                        let ws_key =
                                            normalize_and_resolve_workspace_path(workspace_path)
                                                .to_string_lossy()
                                                .into_owned();
                                        node.mut_spec
                                            .workspace_permissions
                                            .entry(ws_key)
                                            .or_default()
                                            .grant_capability(&effective_cap);
                                        Self::prune_node_and_pinned_sessions_in_tx(
                                            &tx,
                                            &mut node,
                                            Some(&mut session),
                                            true,
                                        )?;
                                    }
                                    _ => {
                                        session
                                            .mut_spec
                                            .permissions
                                            .grant_capability(&effective_cap);
                                        Self::prune_session_permissions_in_tx(
                                            &tx,
                                            &mut session,
                                            None,
                                        )?;
                                    }
                                }
                            }
                            PermissionDecision::AllowNode => {
                                if let Some(nid) = target_node_id.as_ref() {
                                    if let Some(mut node) = Self::load_node_in_tx(&tx, nid)? {
                                        node.mut_spec
                                            .granted_permissions
                                            .grant_capability(&effective_cap);
                                        Self::prune_node_and_pinned_sessions_in_tx(
                                            &tx,
                                            &mut node,
                                            Some(&mut session),
                                            true,
                                        )?;
                                    }
                                }
                            }
                            PermissionDecision::Deny
                            | PermissionDecision::AllowOnce
                            | PermissionDecision::AllowActivation => {}
                        }

                        let mut combined_policy = PermissionPolicyLayer::default();
                        if let Some(nid) = target_node_id.as_ref() {
                            if let Some(node) = Self::load_node_in_tx(&tx, nid)? {
                                combined_policy.merge_from(&node.status.effective_permissions);
                                if let SchedulingMode::Pinned { workspace_path, .. } =
                                    &session.spec.scheduling
                                {
                                    let ws_key =
                                        normalize_and_resolve_workspace_path(workspace_path)
                                            .to_string_lossy()
                                            .into_owned();
                                    if let Some(ws_pol) =
                                        node.mut_spec.workspace_permissions.get(&ws_key)
                                    {
                                        combined_policy.merge_from(ws_pol);
                                    }
                                }
                            }
                        }
                        combined_policy.merge_from(&session.mut_spec.permissions);
                        combined_policy.prune_redundant();
                        let snap = PermissionSnapshot::from_effective_policy(combined_policy);
                        act.status.effective_permission_ref =
                            Some(snap.permission_snapshot_ref.clone());

                        let ev = Self::append_event_in_tx(
                            &tx,
                            &sess_id,
                            Some(activation_id.clone()),
                            None,
                            None,
                            SessionEvent::PermissionResolved {
                                request_id: req_id,
                                decision: res_spec.decision,
                                override_path: res_spec.override_path.clone(),
                                message: res_spec.message.clone(),
                                resulting_snapshot_ref: snap.permission_snapshot_ref,
                            },
                        )?;
                        session.status.event_count = ev.event_seq.value() + 1;
                        events_to_publish.push(ev);
                        should_notify_daemon = true;
                    }
                }
            }

            if act.status.phase == ActivationPhase::WaitingForInteraction
                && act.status.pending_interactions.is_empty()
            {
                act.status.phase = ActivationPhase::Running;
            }

            let mut newly_scheduled = Vec::new();
            if let Some(DesiredActivationPhase::Cancelled) = desired_phase_patch {
                act.mut_spec.desired_phase = DesiredActivationPhase::Cancelled;
                if act.status.phase == ActivationPhase::Queued {
                    act.status.phase = ActivationPhase::Cancelled;
                    act.status.finished_at = Some(Utc::now());
                    let ev = Self::append_event_in_tx(
                        &tx,
                        &sess_id,
                        Some(activation_id.clone()),
                        None,
                        None,
                        SessionEvent::ActivationCancelled,
                    )?;
                    session.status.event_count = ev.event_seq.value() + 1;
                    events_to_publish.push(ev);
                } else if act.status.phase.is_active()
                    && act.status.phase != ActivationPhase::Cancelling
                {
                    act.status.phase = ActivationPhase::Cancelling;
                    let ev = Self::append_event_in_tx(
                        &tx,
                        &sess_id,
                        Some(activation_id.clone()),
                        None,
                        None,
                        SessionEvent::ActivationCancellationRequested,
                    )?;
                    session.status.event_count = ev.event_seq.value() + 1;
                    events_to_publish.push(ev);
                    should_notify_daemon = true;
                }
            }

            act.metadata.generation = act.metadata.generation.next();
            Self::save_activation_in_tx(&tx, &mut act)?;
            Self::save_session_in_tx(&tx, &mut session)?;

            if act.status.phase == ActivationPhase::Cancelled {
                newly_scheduled = Self::schedule_pending_in_tx(&tx, &mut events_to_publish)?;
            }

            let reconcile_notice = if should_notify_daemon {
                act.status
                    .assigned_node
                    .clone()
                    .map(|node_id| ReconcileNotice {
                        node_id,
                        session_id: sess_id,
                        activation_id: activation_id.clone(),
                        lease_epoch: act.status.lease_epoch,
                        desired_phase: act.mut_spec.desired_phase,
                        interaction_responses: act.mut_spec.interaction_responses.clone(),
                    })
            } else {
                None
            };

            tx.commit()?;
            PatchActivationOutcome {
                activation: act,
                reconcile_notice,
                newly_scheduled,
            }
        };

        self.publish_events(events_to_publish);
        self.publish_dispatches(outcome.newly_scheduled.clone());
        if let Some(ref notice) = outcome.reconcile_notice {
            let _ = self.reconcile_tx.send(notice.clone());
        }
        Ok(outcome)
    }

    /// Resumes an idle open session (e.g. after `Interrupted` / `Failed`) without appending
    /// a new user message, creating a `Continuation` activation cleanly.
    pub fn resume_session(
        &self,
        session_id: &SessionId,
    ) -> Result<(ResumeSessionResponse, Vec<ScheduledDispatch>), StoreError> {
        let mut events_to_publish = Vec::new();
        let dispatches;
        let response = {
            let mut conn = self.conn.lock().expect("store mutex poisoned");
            let tx = conn.transaction()?;

            let (target_sid, session) = Self::resolve_open_session_in_tx(&tx, session_id)?;
            if session.status.phase != SessionPhase::Open {
                return Err(StoreError::Conflict(format!(
                    "session {target_sid} is not open (phase: {:?})",
                    session.status.phase
                )));
            }
            if session.status.active_activation_id.is_some() {
                return Err(StoreError::Conflict(format!(
                    "session {target_sid} already has an active activation"
                )));
            }
            let existing_queued: Option<String> = tx
                .query_row(
                    "SELECT activation_id FROM activations WHERE session_id = ?1 AND phase = 'queued' LIMIT 1",
                    params![target_sid.as_str()],
                    |r| r.get(0),
                )
                .optional()?;
            if existing_queued.is_some() {
                return Err(StoreError::Conflict(format!(
                    "session {target_sid} already has a pending continuation activation"
                )));
            }

            let act = Self::create_activation_in_tx(
                &tx,
                CreateActivationRequest {
                    activation_id: None,
                    metadata: CreateMetadata::default(),
                    spec: ActivationSpec {
                        session_id: target_sid.clone(),
                        submission_kind: SubmissionKind::Continuation,
                        input: vec![],
                        model_override: None,
                        tool_policy: QueueToolPolicy::default(),
                    },
                    mut_spec: ActivationMutSpec::default(),
                },
                &mut events_to_publish,
            )?;
            let act_id = ActivationId::new(act.metadata.id.clone());
            dispatches = Self::schedule_pending_in_tx(&tx, &mut events_to_publish)?;
            let updated_act = Self::load_activation_in_tx(&tx, &act_id)?.unwrap_or(act);
            let updated_sess = Self::load_session_in_tx(&tx, &target_sid)?.unwrap_or(session);
            tx.commit()?;
            ResumeSessionResponse {
                session: updated_sess,
                activation: updated_act,
            }
        };

        self.publish_events(events_to_publish);
        self.publish_dispatches(dispatches.clone());
        Ok((response, dispatches))
    }

    pub fn get_activation(
        &self,
        activation_id: &ActivationId,
    ) -> Result<Option<Activation>, StoreError> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        Self::load_activation_from_conn(&conn, activation_id)
    }

    pub fn list_session_activations(
        &self,
        session_id: &SessionId,
    ) -> Result<Vec<Activation>, StoreError> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let mut stmt = conn.prepare(
            "SELECT activation_id, generation, resource_version, created_at, updated_at,
                    labels_json, annotations_json, spec_json, mut_spec_json, status_json
             FROM activations WHERE session_id = ?1 ORDER BY created_at ASC",
        )?;
        let rows = stmt.query_map(params![session_id.as_str()], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, String>(5)?,
                row.get::<_, String>(6)?,
                row.get::<_, String>(7)?,
                row.get::<_, String>(8)?,
                row.get::<_, String>(9)?,
            ))
        })?;
        let mut list = Vec::new();
        for r in rows {
            let (
                id,
                gen,
                rv,
                created_str,
                updated_str,
                labels_json,
                annotations_json,
                spec_json,
                mut_spec_json,
                status_json,
            ) = r?;
            let spec: ActivationSpec = serde_json::from_str(&spec_json)?;
            let mut_spec: ActivationMutSpec = serde_json::from_str(&mut_spec_json)?;
            let status: ActivationStatus = serde_json::from_str(&status_json)?;
            list.push(Activation {
                metadata: ObjectMeta {
                    id,
                    generation: Generation::new(gen as u64),
                    resource_version: ResourceVersion::new(rv as u64),
                    created_at: DateTime::parse_from_rfc3339(&created_str)
                        .map(|d| d.with_timezone(&Utc))
                        .unwrap_or_else(|_| Utc::now()),
                    updated_at: DateTime::parse_from_rfc3339(&updated_str)
                        .map(|d| d.with_timezone(&Utc))
                        .unwrap_or_else(|_| Utc::now()),
                    labels: serde_json::from_str(&labels_json).unwrap_or_default(),
                    annotations: serde_json::from_str(&annotations_json).unwrap_or_default(),
                },
                spec,
                mut_spec,
                status,
            });
        }
        Ok(list)
    }
}
