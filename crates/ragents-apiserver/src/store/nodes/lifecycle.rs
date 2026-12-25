use super::DEFAULT_RUNNING_ACTIVATION_GRACE_MS;
use crate::store::{ReconcileNotice, ScheduledDispatch, SqliteStore, StoreError};
use chrono::{DateTime, Duration, Utc};
use ragents_protocol::*;
use rusqlite::{params, OptionalExtension};

impl SqliteStore {
    pub fn patch_node(
        &self,
        node_id: &NodeId,
        patch: PatchNodeRequest,
    ) -> Result<Node, StoreError> {
        let cluster_snap = self.get_cluster_models_snapshot();
        let mut events_to_publish = Vec::new();
        let mut reconcile_notices = Vec::new();
        let mut dispatches = Vec::new();
        let node = {
            let mut conn = self.conn.lock().expect("store mutex poisoned");
            let tx = conn.transaction()?;
            let mut node = Self::load_node_in_tx(&tx, node_id)?
                .ok_or_else(|| StoreError::NotFound(format!("node {node_id}")))?;

            let mut changed = false;
            if let Some(meta_patch) = patch.metadata {
                changed |= node.metadata.apply_patch(meta_patch);
            }

            let mut should_reschedule = false;
            let mut perms_modified = false;
            let mut ext_modified = false;

            if let Some(ms_patch) = patch.mut_spec {
                should_reschedule = ms_patch.unschedulable == Some(false)
                    || ms_patch.taints.is_some()
                    || ms_patch.max_concurrent_runners.is_some()
                    || ms_patch.default_model.is_some()
                    || ms_patch.use_cluster_models.is_some();

                if let Some(unsched) = ms_patch.unschedulable {
                    node.mut_spec.unschedulable = unsched;
                    changed = true;
                }
                if let Some(prompt_override) = ms_patch.node_prompt_override {
                    node.mut_spec.node_prompt_override = prompt_override;
                    changed = true;
                }
                if let Some(taints) = ms_patch.taints {
                    for t in &taints {
                        t.validate()?;
                    }
                    node.mut_spec.taints = taints;
                    changed = true;
                }
                if let Some(granted) = ms_patch.granted_permissions {
                    node.mut_spec.granted_permissions = granted;
                    perms_modified = true;
                    changed = true;
                }
                if let Some(ws_perms) = ms_patch.workspace_permissions {
                    node.mut_spec.workspace_permissions = ws_perms;
                    perms_modified = true;
                    changed = true;
                }
                if let Some(ext_ov) = ms_patch.extension_overrides {
                    node.mut_spec.extension_overrides = ext_ov;
                    ext_modified = true;
                    changed = true;
                }
                if let Some(extra_exts) = ms_patch.extra_extensions {
                    for ext in &extra_exts {
                        if ext.id.is_local_dev() {
                            return Err(StoreError::Validation(
                                ProtocolValidationError::InvalidExtensionId(
                                    "extra_extensions cannot use 'local:' repo".to_string(),
                                ),
                            ));
                        }
                        crate::extension_catalog::validate_sha256_hex(&ext.sha256).map_err(
                            |e| {
                                StoreError::Validation(ProtocolValidationError::InvalidExtensionId(
                                    e.to_string(),
                                ))
                            },
                        )?;
                    }
                    node.mut_spec.extra_extensions = extra_exts;
                    ext_modified = true;
                    changed = true;
                }
                if let Some(ic_ov) = ms_patch.interceptor_overrides {
                    for ov in &ic_ov {
                        if ov.id.trim().is_empty() {
                            return Err(StoreError::Validation(
                                ProtocolValidationError::InvalidExtensionId(
                                    "interceptor_overrides id cannot be empty".to_string(),
                                ),
                            ));
                        }
                    }
                    node.mut_spec.interceptor_overrides = ic_ov;
                    ext_modified = true;
                    changed = true;
                }
                if let Some(extra_ics) = ms_patch.extra_interceptors {
                    for ic in &extra_ics {
                        if ic.id.trim().is_empty() {
                            return Err(StoreError::Validation(
                                ProtocolValidationError::InvalidExtensionId(
                                    "extra_interceptors id cannot be empty".to_string(),
                                ),
                            ));
                        }
                        if let ClusterInterceptorDriver::Wasm { sha256, .. } = &ic.driver {
                            crate::extension_catalog::validate_sha256_hex(sha256).map_err(|e| {
                                StoreError::Validation(ProtocolValidationError::InvalidExtensionId(
                                    e.to_string(),
                                ))
                            })?;
                        }
                    }
                    node.mut_spec.extra_interceptors = extra_ics;
                    ext_modified = true;
                    changed = true;
                }
                if let Some(local_devs) = ms_patch.local_dev_extensions {
                    for dev in &local_devs {
                        dev.validate()?;
                    }
                    node.mut_spec.local_dev_extensions = local_devs;
                    ext_modified = true;
                    changed = true;
                }
                if let Some(max_runners) = ms_patch.max_concurrent_runners {
                    node.mut_spec.max_concurrent_runners = max_runners.map(|n| n.max(1));
                    changed = true;
                }
                if let Some(max_turns) = ms_patch.max_turns {
                    node.mut_spec.max_turns = max_turns;
                    changed = true;
                }
                if let Some(max_tools) = ms_patch.max_tool_calls_per_turn {
                    node.mut_spec.max_tool_calls_per_turn = max_tools;
                    changed = true;
                }
                if let Some(ws_dirs) = ms_patch.allowed_workspace_dirs {
                    node.mut_spec.allowed_workspace_dirs = ws_dirs;
                    changed = true;
                }
                if let Some(max_cached) = ms_patch.max_cached_extension_versions {
                    node.mut_spec.max_cached_extension_versions = max_cached;
                    changed = true;
                }
                if let Some(default_model) = ms_patch.default_model {
                    node.mut_spec.default_model = default_model;
                    changed = true;
                }
                if let Some(use_cluster) = ms_patch.use_cluster_models {
                    node.mut_spec.use_cluster_models = use_cluster;
                    changed = true;
                }
            }

            if ext_modified {
                let _ = Self::bump_extension_revision_in_tx(&tx)?;
            }
            if changed {
                node.metadata.generation = node.metadata.generation.next();
            }
            let prev_prompt = node.status.effective_node_prompt.clone();
            node.status.apply_merged_config(
                &node.metadata,
                &node.spec,
                &node.mut_spec,
                &cluster_snap.model_ids,
                cluster_snap.default_model.as_deref(),
            );
            if perms_modified {
                Self::prune_node_and_pinned_sessions_in_tx(&tx, &mut node, None, true)?;
            } else {
                Self::save_node_in_tx(&tx, &mut node)?;
            }
            if node.status.effective_node_prompt != prev_prompt {
                let bound_session_ids: Vec<String> = {
                    let mut stmt =
                        tx.prepare("SELECT session_id FROM sessions WHERE bound_node_id = ?1")?;
                    let rows = stmt.query_map(params![node_id.as_str()], |r| r.get(0))?;
                    let mut ids = Vec::new();
                    for r in rows {
                        ids.push(r?);
                    }
                    ids
                };
                for sid_str in bound_session_ids {
                    let sid = SessionId::new(sid_str);
                    if let Some(mut sess) = Self::load_session_in_tx(&tx, &sid)? {
                        if sess.status.active_activation_id.is_none() {
                            if let Some(ref mut parts) = sess.status.latest_prompt_parts {
                                if parts.node_prompt != node.status.effective_node_prompt {
                                    parts.node_prompt = node.status.effective_node_prompt.clone();
                                    Self::save_session_in_tx(&tx, &mut sess)?;
                                }
                            }
                        }
                    }
                }
            }
            Self::evict_untolerated_no_execute_in_tx(
                &tx,
                node_id,
                &node.status.effective_taints,
                &mut events_to_publish,
                &mut reconcile_notices,
            )?;
            if should_reschedule {
                dispatches = Self::schedule_pending_in_tx(&tx, &mut events_to_publish)?;
            }
            tx.commit()?;
            node
        };
        for notice in reconcile_notices {
            let _ = self.reconcile_tx.send(notice);
        }
        self.publish_events(events_to_publish);
        if !dispatches.is_empty() {
            self.publish_dispatches(dispatches);
        }
        Ok(node)
    }

    pub(super) fn evict_untolerated_no_execute_in_tx(
        tx: &rusqlite::Transaction<'_>,
        node_id: &NodeId,
        effective_taints: &[Taint],
        events_out: &mut Vec<SessionEventEnvelope>,
        reconcile_out: &mut Vec<ReconcileNotice>,
    ) -> Result<(), StoreError> {
        if !effective_taints
            .iter()
            .any(|t| t.effect == TaintEffect::NoExecute)
        {
            return Ok(());
        }

        let active_rows: Vec<(String, String)> = {
            let mut stmt = tx.prepare(
                "SELECT activation_id, session_id FROM activations
                 WHERE assigned_node = ?1
                   AND phase IN ('scheduled', 'running', 'waiting_for_interaction')",
            )?;
            let rows = stmt.query_map(params![node_id.as_str()], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?;
            let mut list = Vec::new();
            for r in rows {
                list.push(r?);
            }
            list
        };

        for (act_id_str, sess_id_str) in active_rows {
            let sess_id = SessionId::new(sess_id_str);
            let act_id = ActivationId::new(act_id_str);
            let (Some(mut session), Some(mut act)) = (
                Self::load_session_in_tx(tx, &sess_id)?,
                Self::load_activation_in_tx(tx, &act_id)?,
            ) else {
                continue;
            };
            if tolerates_no_execute_taints(effective_taints, &session.mut_spec.tolerations) {
                continue;
            }
            act.mut_spec.desired_phase = DesiredActivationPhase::Cancelled;
            act.status.phase = ActivationPhase::Cancelling;
            Self::save_activation_in_tx(tx, &mut act)?;

            if session.spec.scheduling.is_floating()
                && session.status.bound_node_id.as_ref() == Some(node_id)
            {
                session.status.bound_node_id = None;
            }
            let ev = Self::append_event_in_tx(
                tx,
                &sess_id,
                Some(act_id.clone()),
                None,
                None,
                SessionEvent::ActivationCancellationRequested,
            )?;
            session.status.event_count = ev.event_seq.value() + 1;
            events_out.push(ev);
            Self::save_session_in_tx(tx, &mut session)?;

            if !reconcile_out
                .iter()
                .any(|n| n.activation_id == act_id && n.node_id == *node_id)
            {
                reconcile_out.push(ReconcileNotice {
                    node_id: node_id.clone(),
                    session_id: sess_id,
                    activation_id: act_id,
                    lease_epoch: act.status.lease_epoch,
                    desired_phase: DesiredActivationPhase::Cancelled,
                    interaction_responses: act.mut_spec.interaction_responses.clone(),
                });
            }
        }

        let bound_floating: Vec<String> = {
            let mut stmt = tx.prepare(
                "SELECT session_id FROM sessions
                 WHERE scheduling_mode = 'floating'
                   AND bound_node_id = ?1",
            )?;
            let rows = stmt.query_map(params![node_id.as_str()], |r| r.get::<_, String>(0))?;
            let mut list = Vec::new();
            for r in rows {
                list.push(r?);
            }
            list
        };
        for sid_str in bound_floating {
            let sid = SessionId::new(sid_str);
            if let Some(mut session) = Self::load_session_in_tx(tx, &sid)? {
                if session.status.active_activation_id.is_none()
                    && !tolerates_no_execute_taints(effective_taints, &session.mut_spec.tolerations)
                {
                    session.status.bound_node_id = None;
                    Self::save_session_in_tx(tx, &mut session)?;
                }
            }
        }

        Ok(())
    }

    pub fn delete_node(&self, node_id: &NodeId) -> Result<Node, StoreError> {
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;

        let node = Self::load_node_in_tx(&tx, node_id)?
            .ok_or_else(|| StoreError::NotFound(format!("node {node_id}")))?;
        if node.status.phase != NodePhase::NotReady {
            return Err(StoreError::Conflict(format!(
                "node {node_id} is currently {:?}; only disconnected (not_ready) nodes can be removed",
                node.status.phase
            )));
        }

        let active_act: Option<String> = tx
            .query_row(
                "SELECT activation_id FROM activations
                 WHERE assigned_node = ?1
                   AND phase IN ('scheduled', 'running', 'waiting_for_interaction', 'cancelling')
                 LIMIT 1",
                params![node_id.as_str()],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(act_id) = active_act {
            return Err(StoreError::Conflict(format!(
                "node {node_id} still has active activation {act_id}; wait for it to finish or cancel it before removing the node"
            )));
        }

        let open_pinned_session: Option<String> = tx
            .query_row(
                "SELECT session_id FROM sessions
                 WHERE scheduling_mode = 'pinned'
                   AND bound_node_id = ?1
                   AND json_extract(status_json, '$.phase') = 'open'
                 LIMIT 1",
                params![node_id.as_str()],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(sess_id) = open_pinned_session {
            return Err(StoreError::Conflict(format!(
                "node {node_id} still has open pinned session {sess_id}; close or delete associated sessions first"
            )));
        }

        // Clear sticky `bound_node_id` on any Floating sessions referencing the deleted node.
        let floating_sess_ids: Vec<String> = {
            let mut stmt = tx.prepare(
                "SELECT session_id FROM sessions
                 WHERE scheduling_mode = 'floating' AND bound_node_id = ?1",
            )?;
            let rows = stmt.query_map(params![node_id.as_str()], |r| r.get::<_, String>(0))?;
            let mut list = Vec::new();
            for r in rows {
                list.push(r?);
            }
            list
        };
        for sid_str in floating_sess_ids {
            let sid = SessionId::new(sid_str);
            if let Some(mut sess) = Self::load_session_in_tx(&tx, &sid)? {
                sess.status.bound_node_id = None;
                Self::save_session_in_tx(&tx, &mut sess)?;
            }
        }

        tx.execute(
            "DELETE FROM nodes WHERE node_id = ?1",
            params![node_id.as_str()],
        )?;
        let _ = Self::next_resource_version(&tx)?;
        tx.commit()?;
        Ok(node)
    }

    /// Two-stage lease patrol:
    /// 1. When `now > lease_expires_at` (e.g. 30s):
    ///    - Marks `Ready` nodes as `NotReady`.
    ///    - Unstarted `Scheduled` activations on expired nodes are immediately rescheduled (`Floating`)
    ///      or marked `Interrupted` (`Pinned`).
    ///    - Already-executing (`Running` / `WaitingForInteraction` / `Cancelling`) activations remain
    ///      alive during `running_grace_ms` (default 5 minutes) so cross-internet network blips can
    ///      recover seamlessly upon daemon reconnect.
    /// 2. When `now > lease_expires_at + running_grace_ms`:
    ///    - Marks remaining `Running` / `WaitingForInteraction` / `Cancelling` activations on the
    ///      long-dead node as `Interrupted` and bumps `lease_epoch`.
    pub fn patrol_expired_leases(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Vec<ScheduledDispatch>, StoreError> {
        self.patrol_expired_leases_with_grace(now, DEFAULT_RUNNING_ACTIVATION_GRACE_MS)
    }

    pub fn patrol_expired_leases_with_grace(
        &self,
        now: DateTime<Utc>,
        running_grace_ms: u64,
    ) -> Result<Vec<ScheduledDispatch>, StoreError> {
        let mut events_to_publish = Vec::new();
        let dispatches;
        {
            let mut conn = self.conn.lock().expect("store mutex poisoned");
            let tx = conn.transaction()?;

            let expired_nodes: Vec<(String, String, String)> = {
                let mut stmt = tx.prepare(
                    "SELECT node_id, status_json, lease_expires_at FROM nodes WHERE lease_expires_at < ?1",
                )?;
                let rows = stmt.query_map(params![now.to_rfc3339()], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                })?;
                let mut list = Vec::new();
                for r in rows {
                    list.push(r?);
                }
                list
            };

            let grace_cutoff = now - Duration::milliseconds(running_grace_ms as i64);

            for (node_id_str, status_json, lease_expires_str) in expired_nodes {
                let mut status: NodeStatus = serde_json::from_str(&status_json)?;
                if status.phase == NodePhase::Ready {
                    status.phase = NodePhase::NotReady;
                    status.active_runners = 0;
                    let rv = Self::next_resource_version(&tx)?;
                    tx.execute(
                        "UPDATE nodes SET resource_version = ?1, status_json = ?2 WHERE node_id = ?3",
                        params![
                            rv.value() as i64,
                            serde_json::to_string(&status)?,
                            node_id_str,
                        ],
                    )?;
                }

                let dead_node = NodeId::new(node_id_str);
                let lease_expired_at = DateTime::parse_from_rfc3339(&lease_expires_str)
                    .map(|d| d.with_timezone(&Utc))
                    .unwrap_or(now);
                let grace_exceeded = lease_expired_at <= grace_cutoff;

                let phase_query = if grace_exceeded {
                    "SELECT activation_id FROM activations
                     WHERE assigned_node = ?1
                       AND phase IN ('scheduled', 'running', 'waiting_for_interaction', 'cancelling')"
                } else {
                    "SELECT activation_id FROM activations
                     WHERE assigned_node = ?1
                       AND phase = 'scheduled'"
                };

                let affected: Vec<String> = {
                    let mut stmt = tx.prepare(phase_query)?;
                    let rows =
                        stmt.query_map(params![dead_node.as_str()], |r| r.get::<_, String>(0))?;
                    let mut ids = Vec::new();
                    for r in rows {
                        ids.push(r?);
                    }
                    ids
                };

                for act_id_str in affected {
                    let act_id = ActivationId::new(act_id_str);
                    let mut act = Self::load_activation_in_tx(&tx, &act_id)?
                        .ok_or_else(|| StoreError::NotFound(format!("activation {act_id}")))?;
                    let mut session = Self::load_session_in_tx(&tx, &act.spec.session_id)?
                        .ok_or_else(|| {
                            StoreError::NotFound(format!("session {}", act.spec.session_id))
                        })?;

                    let bumped_epoch = act.status.lease_epoch.next();
                    act.status.lease_epoch = bumped_epoch;

                    if session.spec.scheduling.is_floating()
                        && act.status.phase == ActivationPhase::Scheduled
                    {
                        act.status.phase = ActivationPhase::Queued;
                        act.status.assigned_node = None;
                        session.status.active_activation_id = None;
                        Self::save_activation_in_tx(&tx, &mut act)?;
                        Self::save_session_in_tx(&tx, &mut session)?;
                    } else {
                        let reason = format!(
                            "Node {} lease expired while activation was in {:?} phase",
                            dead_node, act.status.phase
                        );
                        act.status.phase = ActivationPhase::Interrupted;
                        act.status.error = Some(reason.clone());
                        act.status.finished_at = Some(now);
                        if session.status.active_activation_id.as_ref() == Some(&act_id) {
                            session.status.active_activation_id = None;
                        }
                        session.status.last_error = Some(reason.clone());

                        let ev = Self::append_event_in_tx(
                            &tx,
                            &session.metadata.id.clone().into(),
                            Some(act_id.clone()),
                            None,
                            None,
                            SessionEvent::ActivationInterrupted { reason },
                        )?;
                        session.status.event_count = ev.event_seq.value() + 1;
                        events_to_publish.push(ev);

                        Self::save_activation_in_tx(&tx, &mut act)?;
                        Self::save_session_in_tx(&tx, &mut session)?;
                    }
                }
            }

            dispatches = Self::schedule_pending_in_tx(&tx, &mut events_to_publish)?;
            tx.commit()?;
        }

        self.publish_events(events_to_publish);
        self.publish_dispatches(dispatches.clone());
        Ok(dispatches)
    }
}
