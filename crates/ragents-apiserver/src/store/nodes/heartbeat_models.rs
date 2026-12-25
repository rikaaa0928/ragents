use crate::store::{
    ClusterModelSnapshot, ReconcileNotice, ScheduledDispatch, SqliteStore, StoreError,
};
use chrono::{DateTime, Duration, Utc};
use ragents_protocol::*;
use rusqlite::params;
use std::collections::BTreeMap;

impl SqliteStore {
    pub fn heartbeat_node(
        &self,
        node_id: &NodeId,
        active_runners: u32,
        lease_ttl_ms: u64,
    ) -> Result<(Node, Vec<ScheduledDispatch>), StoreError> {
        self.heartbeat_node_with_activations(node_id, active_runners, None, None, lease_ttl_ms)
    }

    pub fn heartbeat_node_with_activations(
        &self,
        node_id: &NodeId,
        active_runners: u32,
        running_activation_ids: Option<Vec<ActivationId>>,
        installed_extensions: Option<Vec<NodeExtensionStatus>>,
        lease_ttl_ms: u64,
    ) -> Result<(Node, Vec<ScheduledDispatch>), StoreError> {
        let mut events_to_publish = Vec::new();
        let mut reconcile_notices = Vec::new();
        let dispatches;
        let node = {
            let mut conn = self.conn.lock().expect("store mutex poisoned");
            let tx = conn.transaction()?;

            let mut node = Self::load_node_in_tx(&tx, node_id)?
                .ok_or_else(|| StoreError::NotFound(format!("node {node_id}")))?;

            let rv = Self::next_resource_version(&tx)?;
            let now = Utc::now();
            let expires_at = now + Duration::milliseconds(lease_ttl_ms as i64);

            if let Some(ref reported_ids) = running_activation_ids {
                Self::reconcile_node_running_activations_in_tx(
                    &tx,
                    node_id,
                    reported_ids,
                    false,
                    now,
                    &mut events_to_publish,
                    &mut reconcile_notices,
                )?;
            }

            node.status.phase = NodePhase::Ready;
            node.status.active_runners = active_runners;
            if let Some(ext_statuses) = installed_extensions {
                node.status.installed_extensions = ext_statuses;
            }
            node.status.last_heartbeat_at = now;
            node.status.lease_expires_at = expires_at;
            node.metadata.resource_version = rv;
            node.metadata.updated_at = now;

            tx.execute(
                "UPDATE nodes SET resource_version = ?1, updated_at = ?2, status_json = ?3, lease_expires_at = ?4 WHERE node_id = ?5",
                params![
                    rv.value() as i64,
                    now.to_rfc3339(),
                    serde_json::to_string(&node.status)?,
                    expires_at.to_rfc3339(),
                    node_id.as_str(),
                ],
            )?;

            dispatches = Self::schedule_pending_in_tx(&tx, &mut events_to_publish)?;
            tx.commit()?;
            node
        };

        for notice in reconcile_notices {
            let _ = self.reconcile_tx.send(notice);
        }
        self.publish_events(events_to_publish);
        self.publish_dispatches(dispatches.clone());
        Ok((node, dispatches))
    }

    pub(super) fn reconcile_node_running_activations_in_tx(
        tx: &rusqlite::Transaction<'_>,
        node_id: &NodeId,
        reported_ids: &[ActivationId],
        is_register: bool,
        now: DateTime<Utc>,
        events_out: &mut Vec<SessionEventEnvelope>,
        reconcile_out: &mut Vec<ReconcileNotice>,
    ) -> Result<(), StoreError> {
        let server_active_ids: Vec<String> = {
            let mut stmt = tx.prepare(
                "SELECT activation_id FROM activations
                 WHERE assigned_node = ?1
                   AND phase IN ('running', 'waiting_for_interaction', 'cancelling')",
            )?;
            let rows = stmt.query_map(params![node_id.as_str()], |r| r.get::<_, String>(0))?;
            let mut ids = Vec::new();
            for r in rows {
                ids.push(r?);
            }
            ids
        };

        // 1. Check activations that api-server thinks are running on `node_id`
        for act_id_str in server_active_ids {
            let act_id = ActivationId::new(act_id_str);
            let Some(mut act) = Self::load_activation_in_tx(tx, &act_id)? else {
                continue;
            };
            if reported_ids.iter().any(|r| r == &act_id) {
                if is_register
                    && (act.mut_spec.desired_phase == DesiredActivationPhase::Cancelled
                        || !act.mut_spec.interaction_responses.is_empty())
                {
                    reconcile_out.push(ReconcileNotice {
                        node_id: node_id.clone(),
                        session_id: act.spec.session_id.clone(),
                        activation_id: act_id,
                        lease_epoch: act.status.lease_epoch,
                        desired_phase: act.mut_spec.desired_phase,
                        interaction_responses: act.mut_spec.interaction_responses.clone(),
                    });
                }
            } else {
                let mut session =
                    Self::load_session_in_tx(tx, &act.spec.session_id)?.ok_or_else(|| {
                        StoreError::NotFound(format!("session {}", act.spec.session_id))
                    })?;
                act.status.lease_epoch = act.status.lease_epoch.next();
                let reason = format!(
                    "Node {} reported activation is no longer running (was in {:?} phase)",
                    node_id, act.status.phase
                );
                act.status.phase = ActivationPhase::Interrupted;
                act.status.error = Some(reason.clone());
                act.status.finished_at = Some(now);
                if session.status.active_activation_id.as_ref() == Some(&act_id) {
                    session.status.active_activation_id = None;
                }
                session.status.last_error = Some(reason.clone());

                let ev = Self::append_event_in_tx(
                    tx,
                    &session.metadata.id.clone().into(),
                    Some(act_id.clone()),
                    None,
                    None,
                    SessionEvent::ActivationInterrupted { reason },
                )?;
                session.status.event_count = ev.event_seq.value() + 1;
                events_out.push(ev);

                Self::save_activation_in_tx(tx, &mut act)?;
                Self::save_session_in_tx(tx, &mut session)?;
            }
        }

        // 2. Check activations that the daemon claims it is running
        for reported_id in reported_ids {
            let act_opt = Self::load_activation_in_tx(tx, reported_id)?;
            let should_kill = match &act_opt {
                None => true,
                Some(act) => {
                    act.status.assigned_node.as_ref() != Some(node_id)
                        || act.status.phase.is_terminal()
                        || act.mut_spec.desired_phase == DesiredActivationPhase::Cancelled
                }
            };
            if should_kill
                && !reconcile_out
                    .iter()
                    .any(|r| &r.activation_id == reported_id)
            {
                reconcile_out.push(ReconcileNotice {
                    node_id: node_id.clone(),
                    session_id: act_opt
                        .as_ref()
                        .map(|a| a.spec.session_id.clone())
                        .unwrap_or_else(|| SessionId::new("orphan")),
                    activation_id: reported_id.clone(),
                    lease_epoch: act_opt
                        .as_ref()
                        .map(|a| a.status.lease_epoch)
                        .unwrap_or_else(|| LeaseEpoch::new(0)),
                    desired_phase: DesiredActivationPhase::Cancelled,
                    interaction_responses: BTreeMap::new(),
                });
            }
        }

        Ok(())
    }

    pub(crate) fn refresh_nodes_with_cluster_models_in_tx(
        tx: &rusqlite::Transaction<'_>,
        snap: &ClusterModelSnapshot,
    ) -> Result<Vec<Node>, StoreError> {
        let mut updated_nodes = Vec::new();
        let nodes = Self::load_all_nodes_from_conn(tx)?;
        for mut node in nodes {
            if !node.status.use_cluster_models {
                continue;
            }
            let prev_supported = node.status.supported_models.clone();
            let prev_default = node.status.default_model.clone();
            node.status.apply_merged_config(
                &node.metadata,
                &node.spec,
                &node.mut_spec,
                &snap.model_ids,
                snap.default_model.as_deref(),
            );
            if node.status.supported_models != prev_supported
                || node.status.default_model != prev_default
            {
                Self::save_node_in_tx(tx, &mut node)?;
                updated_nodes.push(node);
            }
        }
        Ok(updated_nodes)
    }

    pub fn refresh_nodes_with_cluster_models(
        &self,
        snap: &ClusterModelSnapshot,
    ) -> Result<(Vec<ScheduledDispatch>, Vec<Node>), StoreError> {
        let mut events_to_publish = Vec::new();
        let updated_nodes;
        let dispatches;
        {
            let mut conn = self.conn.lock().expect("store mutex poisoned");
            let tx = conn.transaction()?;
            updated_nodes = Self::refresh_nodes_with_cluster_models_in_tx(&tx, snap)?;
            dispatches = Self::schedule_pending_in_tx(&tx, &mut events_to_publish)?;
            tx.commit()?;
        }

        self.publish_events(events_to_publish);
        self.publish_dispatches(dispatches.clone());
        Ok((dispatches, updated_nodes))
    }

    pub fn list_nodes(&self) -> Result<Vec<Node>, StoreError> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        Self::load_all_nodes_from_conn(&conn)
    }

    pub fn get_node(&self, node_id: &NodeId) -> Result<Option<Node>, StoreError> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        Self::load_node_from_conn(&conn, node_id)
    }
}
