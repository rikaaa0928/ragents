use super::merge_node_supported_models;
use crate::store::{
    ClusterModelSnapshot, ReconcileNotice, ScheduledDispatch, SqliteStore, StoreError,
};
use chrono::{DateTime, Duration, Utc};
use ragents_protocol::*;
use rusqlite::{params, OptionalExtension};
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

            let (spec_json, status_json): (String, String) = tx
                .query_row(
                    "SELECT spec_json, status_json FROM nodes WHERE node_id = ?1",
                    params![node_id.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?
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

            let spec: NodeSpec = serde_json::from_str(&spec_json)?;
            let mut status: NodeStatus = serde_json::from_str(&status_json)?;
            status.phase = NodePhase::Ready;
            status.active_runners = active_runners;
            if let Some(ext_statuses) = installed_extensions {
                status.installed_extensions = ext_statuses;
            }
            status.last_heartbeat_at = now;
            status.lease_expires_at = expires_at;

            tx.execute(
                "UPDATE nodes SET resource_version = ?1, status_json = ?2, lease_expires_at = ?3 WHERE node_id = ?4",
                params![
                    rv.value() as i64,
                    serde_json::to_string(&status)?,
                    expires_at.to_rfc3339(),
                    node_id.as_str(),
                ],
            )?;

            let mut hb_meta = ObjectMeta::new(node_id.as_str(), rv);
            hb_meta.labels = spec.labels.clone();
            hb_meta.updated_at = status.last_heartbeat_at;
            let node = Node {
                metadata: hb_meta,
                spec,
                status,
            };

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
                // Still running on daemon: on reconnect (`RegisterNode`), re-push any pending
                // cancellation or permission interaction responses that arrived while offline.
                if is_register
                    && (act.spec.desired_phase == DesiredActivationPhase::Cancelled
                        || !act.spec.interaction_responses.is_empty())
                {
                    reconcile_out.push(ReconcileNotice {
                        node_id: node_id.clone(),
                        session_id: act.spec.session_id.clone(),
                        activation_id: act_id,
                        lease_epoch: act.status.lease_epoch,
                        desired_phase: act.spec.desired_phase,
                        interaction_responses: act.spec.interaction_responses.clone(),
                    });
                }
            } else {
                // Node is online and reported its active activations, and `act_id` is gone
                // (e.g. daemon restarted or worker crashed). Mark Interrupted immediately!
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

        // 2. Check activations that the daemon claims it is running: if any is already terminal
        // or not assigned to this node, immediately instruct the daemon to cancel & kill it.
        for reported_id in reported_ids {
            let act_opt = Self::load_activation_in_tx(tx, reported_id)?;
            let should_kill = match &act_opt {
                None => true,
                Some(act) => {
                    act.status.assigned_node.as_ref() != Some(node_id)
                        || act.status.phase.is_terminal()
                        || act.spec.desired_phase == DesiredActivationPhase::Cancelled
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

    pub fn refresh_nodes_with_cluster_models(
        &self,
        snap: &ClusterModelSnapshot,
    ) -> Result<Vec<ScheduledDispatch>, StoreError> {
        let mut events_to_publish = Vec::new();
        let dispatches;
        {
            let mut conn = self.conn.lock().expect("store mutex poisoned");
            let tx = conn.transaction()?;

            let rows: Vec<(String, String)> = {
                let mut stmt = tx.prepare("SELECT node_id, status_json FROM nodes")?;
                let mapped =
                    stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
                let mut list = Vec::new();
                for r in mapped {
                    list.push(r?);
                }
                list
            };

            for (node_id_str, status_json) in rows {
                let mut status: NodeStatus = serde_json::from_str(&status_json)?;
                if !status.use_cluster_models {
                    continue;
                }
                let next_supported = merge_node_supported_models(
                    &status.local_models,
                    status.use_cluster_models,
                    &snap.model_ids,
                );
                let next_default = status
                    .local_default_model
                    .clone()
                    .or_else(|| snap.default_model.clone());
                if status.supported_models != next_supported || status.default_model != next_default
                {
                    status.supported_models = next_supported;
                    status.default_model = next_default;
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
            }

            dispatches = Self::schedule_pending_in_tx(&tx, &mut events_to_publish)?;
            tx.commit()?;
        }

        self.publish_events(events_to_publish);
        self.publish_dispatches(dispatches.clone());
        Ok(dispatches)
    }

    pub fn list_nodes(&self) -> Result<Vec<Node>, StoreError> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let mut stmt = conn.prepare(
            "SELECT node_id, resource_version, spec_json, status_json FROM nodes ORDER BY node_id ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            let node_id: String = row.get(0)?;
            let rv: i64 = row.get(1)?;
            let spec_json: String = row.get(2)?;
            let status_json: String = row.get(3)?;
            Ok((node_id, rv as u64, spec_json, status_json))
        })?;

        let mut nodes = Vec::new();
        for r in rows {
            let (node_id, rv, spec_json, status_json) = r?;
            let spec: NodeSpec = serde_json::from_str(&spec_json)?;
            let status: NodeStatus = serde_json::from_str(&status_json)?;
            let mut meta = ObjectMeta::new(node_id, ResourceVersion::new(rv));
            meta.labels = spec.labels.clone();
            meta.updated_at = status.last_heartbeat_at;
            nodes.push(Node {
                metadata: meta,
                spec,
                status,
            });
        }
        Ok(nodes)
    }

    pub fn get_node(&self, node_id: &NodeId) -> Result<Option<Node>, StoreError> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let row: Option<(i64, String, String)> = conn
            .query_row(
                "SELECT resource_version, spec_json, status_json FROM nodes WHERE node_id = ?1",
                params![node_id.as_str()],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;

        match row {
            Some((rv, spec_json, status_json)) => {
                let spec: NodeSpec = serde_json::from_str(&spec_json)?;
                let status: NodeStatus = serde_json::from_str(&status_json)?;
                let mut meta = ObjectMeta::new(node_id.as_str(), ResourceVersion::new(rv as u64));
                meta.labels = spec.labels.clone();
                meta.updated_at = status.last_heartbeat_at;
                Ok(Some(Node {
                    metadata: meta,
                    spec,
                    status,
                }))
            }
            None => Ok(None),
        }
    }
}
