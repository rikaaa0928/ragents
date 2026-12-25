mod heartbeat_models;
mod lifecycle;

use super::{ResourceRow, ScheduledDispatch, SqliteStore, StoreError};
use chrono::{Duration, Utc};
use ragents_protocol::*;
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::BTreeMap;

/// Grace period (5 minutes) after a node's heartbeat lease expires (`NodePhase::NotReady`)
/// before already-running activations (`Running` / `WaitingForInteraction` / `Cancelling`)
/// are forcefully marked `Interrupted`. If the node reconnects within this window and still
/// reports the activation in `running_activation_ids`, execution continues seamlessly.
pub const DEFAULT_RUNNING_ACTIVATION_GRACE_MS: u64 = 300_000;

fn default_allowed_dirs() -> Vec<String> {
    let mut dirs = vec!["/tmp".to_string()];
    let sys_tmp = std::env::temp_dir().to_string_lossy().to_string();
    if !dirs.contains(&sys_tmp) {
        dirs.push(sys_tmp);
    }
    dirs
}

impl SqliteStore {
    pub(crate) fn load_node_from_conn(
        conn: &Connection,
        node_id: &NodeId,
    ) -> Result<Option<Node>, StoreError> {
        let row = conn
            .query_row(
                "SELECT generation, resource_version, created_at, updated_at,
                        labels_json, annotations_json, spec_json, mut_spec_json, status_json
                 FROM nodes WHERE node_id = ?1",
                params![node_id.as_str()],
                |r| ResourceRow::from_row(r, 0),
            )
            .optional()?;
        match row {
            Some(r) => {
                let (metadata, spec, mut_spec, status) = r.into_parts(node_id.to_string())?;
                Ok(Some(Node {
                    metadata,
                    spec,
                    mut_spec,
                    status,
                }))
            }
            None => Ok(None),
        }
    }

    pub(crate) fn load_node_in_tx(
        tx: &rusqlite::Transaction<'_>,
        node_id: &NodeId,
    ) -> Result<Option<Node>, StoreError> {
        Self::load_node_from_conn(tx, node_id)
    }

    pub(crate) fn load_all_nodes_from_conn(conn: &Connection) -> Result<Vec<Node>, StoreError> {
        let mut stmt = conn.prepare(
            "SELECT node_id, generation, resource_version, created_at, updated_at,
                    labels_json, annotations_json, spec_json, mut_spec_json, status_json
             FROM nodes ORDER BY node_id ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((r.get::<_, String>(0)?, ResourceRow::from_row(r, 1)?))
        })?;
        let mut nodes = Vec::new();
        for r in rows {
            let (node_id, row) = r?;
            let (metadata, spec, mut_spec, status) = row.into_parts(node_id)?;
            nodes.push(Node {
                metadata,
                spec,
                mut_spec,
                status,
            });
        }
        Ok(nodes)
    }

    pub(crate) fn save_node_in_tx(
        tx: &rusqlite::Transaction<'_>,
        node: &mut Node,
    ) -> Result<(), StoreError> {
        let rv = Self::next_resource_version(tx)?;
        node.metadata.resource_version = rv;
        node.metadata.updated_at = Utc::now();
        node.status.effective_labels = compute_effective_node_labels(&node.spec, &node.metadata);
        node.status.effective_node_prompt =
            compute_effective_node_prompt(&node.spec, &node.mut_spec);
        node.status.effective_permissions =
            compute_effective_node_permissions(&node.spec, &node.mut_spec);
        node.status.effective_taints = compute_effective_node_taints(&node.spec, &node.mut_spec);
        tx.execute(
            "UPDATE nodes SET
                generation = ?1,
                resource_version = ?2,
                updated_at = ?3,
                labels_json = ?4,
                annotations_json = ?5,
                spec_json = ?6,
                mut_spec_json = ?7,
                status_json = ?8
             WHERE node_id = ?9",
            params![
                node.metadata.generation.value() as i64,
                rv.value() as i64,
                node.metadata.updated_at.to_rfc3339(),
                serde_json::to_string(&node.metadata.labels)?,
                serde_json::to_string(&node.metadata.annotations)?,
                serde_json::to_string(&node.spec)?,
                serde_json::to_string(&node.mut_spec)?,
                serde_json::to_string(&node.status)?,
                node.metadata.id,
            ],
        )?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn register_node(
        &self,
        node_id: NodeId,
        hostname: String,
        os: String,
        arch: String,
        labels: BTreeMap<String, String>,
        supported_models: Vec<String>,
        default_model: Option<String>,
        installed_extensions: Vec<NodeExtensionStatus>,
        max_concurrent_runners: u32,
        lease_ttl_ms: u64,
    ) -> Result<(Node, Vec<ScheduledDispatch>), StoreError> {
        self.register_node_with_workspace_dirs(
            node_id,
            hostname,
            os,
            arch,
            labels,
            supported_models,
            default_model,
            installed_extensions,
            default_allowed_dirs(),
            max_concurrent_runners,
            lease_ttl_ms,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn register_node_with_workspace_dirs(
        &self,
        node_id: NodeId,
        hostname: String,
        os: String,
        arch: String,
        labels: BTreeMap<String, String>,
        supported_models: Vec<String>,
        default_model: Option<String>,
        installed_extensions: Vec<NodeExtensionStatus>,
        allowed_workspace_dirs: Vec<String>,
        max_concurrent_runners: u32,
        lease_ttl_ms: u64,
    ) -> Result<(Node, Vec<ScheduledDispatch>), StoreError> {
        self.register_node_with_seed(
            node_id,
            hostname,
            os,
            arch,
            labels,
            supported_models,
            default_model,
            None,
            PermissionPolicyLayer::default(),
            installed_extensions,
            allowed_workspace_dirs,
            max_concurrent_runners,
            lease_ttl_ms,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn register_node_with_seed(
        &self,
        node_id: NodeId,
        hostname: String,
        os: String,
        arch: String,
        labels: BTreeMap<String, String>,
        supported_models: Vec<String>,
        default_model: Option<String>,
        default_system_prompt: Option<String>,
        default_permissions: PermissionPolicyLayer,
        installed_extensions: Vec<NodeExtensionStatus>,
        allowed_workspace_dirs: Vec<String>,
        max_concurrent_runners: u32,
        lease_ttl_ms: u64,
    ) -> Result<(Node, Vec<ScheduledDispatch>), StoreError> {
        self.register_node_with_running_activations(
            node_id,
            hostname,
            os,
            arch,
            labels,
            supported_models,
            default_model,
            default_system_prompt,
            default_permissions,
            installed_extensions,
            allowed_workspace_dirs,
            max_concurrent_runners,
            lease_ttl_ms,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn register_node_with_running_activations(
        &self,
        node_id: NodeId,
        hostname: String,
        os: String,
        arch: String,
        labels: BTreeMap<String, String>,
        local_models: Vec<String>,
        default_model: Option<String>,
        default_system_prompt: Option<String>,
        default_permissions: PermissionPolicyLayer,
        installed_extensions: Vec<NodeExtensionStatus>,
        allowed_workspace_dirs: Vec<String>,
        max_concurrent_runners: u32,
        lease_ttl_ms: u64,
        running_activation_ids: Option<Vec<ActivationId>>,
    ) -> Result<(Node, Vec<ScheduledDispatch>), StoreError> {
        self.register_node_with_models_and_running_activations(
            node_id,
            hostname,
            os,
            arch,
            labels,
            local_models,
            true,
            default_model,
            default_system_prompt,
            default_permissions,
            installed_extensions,
            allowed_workspace_dirs,
            max_concurrent_runners,
            lease_ttl_ms,
            running_activation_ids,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn register_node_with_models_and_running_activations(
        &self,
        node_id: NodeId,
        hostname: String,
        os: String,
        arch: String,
        labels: BTreeMap<String, String>,
        local_models: Vec<String>,
        use_cluster_models: bool,
        local_default_model: Option<String>,
        default_system_prompt: Option<String>,
        default_permissions: PermissionPolicyLayer,
        installed_extensions: Vec<NodeExtensionStatus>,
        allowed_workspace_dirs: Vec<String>,
        max_concurrent_runners: u32,
        lease_ttl_ms: u64,
        running_activation_ids: Option<Vec<ActivationId>>,
    ) -> Result<(Node, Vec<ScheduledDispatch>), StoreError> {
        self.register_node_with_models_taints_and_running_activations(
            node_id,
            hostname,
            os,
            arch,
            labels,
            Vec::new(),
            local_models,
            use_cluster_models,
            local_default_model,
            default_system_prompt,
            default_permissions,
            installed_extensions,
            allowed_workspace_dirs,
            max_concurrent_runners,
            lease_ttl_ms,
            running_activation_ids,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn register_node_with_models_taints_and_running_activations(
        &self,
        node_id: NodeId,
        hostname: String,
        os: String,
        arch: String,
        labels: BTreeMap<String, String>,
        taints: Vec<Taint>,
        local_models: Vec<String>,
        use_cluster_models: bool,
        local_default_model: Option<String>,
        default_system_prompt: Option<String>,
        default_permissions: PermissionPolicyLayer,
        installed_extensions: Vec<NodeExtensionStatus>,
        allowed_workspace_dirs: Vec<String>,
        max_concurrent_runners: u32,
        lease_ttl_ms: u64,
        running_activation_ids: Option<Vec<ActivationId>>,
    ) -> Result<(Node, Vec<ScheduledDispatch>), StoreError> {
        let node_spec = NodeSpec {
            labels,
            node_prompt: default_system_prompt,
            base_permissions: default_permissions,
            base_taints: taints,
            local_models,
            local_default_model,
            use_cluster_models,
            max_concurrent_runners: max_concurrent_runners.max(1),
            allowed_workspace_dirs,
            ..Default::default()
        };
        self.register_node_with_spec(
            node_id,
            hostname,
            os,
            arch,
            node_spec,
            installed_extensions,
            lease_ttl_ms,
            running_activation_ids,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn register_node_with_spec(
        &self,
        node_id: NodeId,
        hostname: String,
        os: String,
        arch: String,
        mut node_spec: NodeSpec,
        installed_extensions: Vec<NodeExtensionStatus>,
        lease_ttl_ms: u64,
        running_activation_ids: Option<Vec<ActivationId>>,
    ) -> Result<(Node, Vec<ScheduledDispatch>), StoreError> {
        if !node_id.is_safe_identifier() {
            return Err(StoreError::Validation(
                ProtocolValidationError::InvalidIdentifier(node_id.to_string()),
            ));
        }
        for taint in &node_spec.base_taints {
            taint.validate()?;
        }
        if node_spec.allowed_workspace_dirs.is_empty() {
            node_spec.allowed_workspace_dirs = default_allowed_dirs();
        }
        node_spec.max_concurrent_runners = node_spec.max_concurrent_runners.max(1);

        let cluster_snap = self.get_cluster_models_snapshot();

        let mut events_to_publish = Vec::new();
        let mut reconcile_notices = Vec::new();
        let mut dispatches;
        let node = {
            let mut conn = self.conn.lock().expect("store mutex poisoned");
            let tx = conn.transaction()?;
            let rv = Self::next_resource_version(&tx)?;
            let now = Utc::now();
            let expires_at = now + Duration::milliseconds(lease_ttl_ms as i64);

            if let Some(ref reported_ids) = running_activation_ids {
                Self::reconcile_node_running_activations_in_tx(
                    &tx,
                    &node_id,
                    reported_ids,
                    true,
                    now,
                    &mut events_to_publish,
                    &mut reconcile_notices,
                )?;
            }

            let active_count: u32 = tx.query_row(
                "SELECT COUNT(*) FROM activations WHERE assigned_node = ?1 AND phase IN ('scheduled', 'running', 'waiting_for_interaction', 'cancelling')",
                params![node_id.as_str()],
                |r| r.get(0),
            )?;

            let existing = Self::load_node_in_tx(&tx, &node_id)?;

            // On every RegisterNode (daemon startup/reconnect), refresh `spec` from `daemon.toml`
            // while preserving control-plane `metadata.{labels, annotations}` and `mut_spec`.
            let (mut meta, mut_spec) = match existing {
                Some(prev) => {
                    let mut m = prev.metadata;
                    m.resource_version = rv;
                    m.updated_at = now;
                    (m, prev.mut_spec)
                }
                None => (
                    ObjectMeta::new(node_id.as_str(), rv),
                    NodeMutSpec::default(),
                ),
            };
            meta.created_at = meta.created_at.min(now);

            let mut status = NodeStatus {
                phase: NodePhase::Ready,
                hostname,
                os,
                arch,
                effective_labels: BTreeMap::new(),
                local_models: Vec::new(),
                use_cluster_models: true,
                supported_models: Vec::new(),
                default_model: None,
                installed_extensions,
                allowed_workspace_dirs: Vec::new(),
                effective_node_prompt: String::new(),
                effective_permissions: PermissionPolicyLayer::default(),
                effective_taints: Vec::new(),
                max_concurrent_runners: 4,
                max_turns: None,
                max_tool_calls_per_turn: 10,
                max_cached_extension_versions: 3,
                active_runners: active_count,
                last_heartbeat_at: now,
                lease_expires_at: expires_at,
            };
            status.apply_merged_config(
                &meta,
                &node_spec,
                &mut_spec,
                &cluster_snap.model_ids,
                cluster_snap.default_model.as_deref(),
            );

            let effective_node_prompt = status.effective_node_prompt.clone();
            let effective_taints = status.effective_taints.clone();

            let node = Node {
                metadata: meta,
                spec: node_spec,
                mut_spec,
                status,
            };

            tx.execute(
                "INSERT INTO nodes (
                    node_id, generation, resource_version, created_at, updated_at,
                    labels_json, annotations_json, spec_json, mut_spec_json, status_json, lease_expires_at
                 )
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
                 ON CONFLICT(node_id) DO UPDATE SET
                    generation = excluded.generation,
                    resource_version = excluded.resource_version,
                    updated_at = excluded.updated_at,
                    labels_json = excluded.labels_json,
                    annotations_json = excluded.annotations_json,
                    spec_json = excluded.spec_json,
                    mut_spec_json = excluded.mut_spec_json,
                    status_json = excluded.status_json,
                    lease_expires_at = excluded.lease_expires_at",
                params![
                    node_id.as_str(),
                    node.metadata.generation.value() as i64,
                    rv.value() as i64,
                    node.metadata.created_at.to_rfc3339(),
                    node.metadata.updated_at.to_rfc3339(),
                    serde_json::to_string(&node.metadata.labels)?,
                    serde_json::to_string(&node.metadata.annotations)?,
                    serde_json::to_string(&node.spec)?,
                    serde_json::to_string(&node.mut_spec)?,
                    serde_json::to_string(&node.status)?,
                    expires_at.to_rfc3339(),
                ],
            )?;

            // Synchronize `latest_prompt_parts.node_prompt` for sessions currently bound to this node
            // so the Inspector immediately displays the refreshed `effective_node_prompt` after daemon restart.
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
                    if let Some(ref mut parts) = sess.status.latest_prompt_parts {
                        if parts.node_prompt != effective_node_prompt {
                            parts.node_prompt = effective_node_prompt.clone();
                            Self::save_session_in_tx(&tx, &mut sess)?;
                        }
                    }
                }
            }

            Self::evict_untolerated_no_execute_in_tx(
                &tx,
                &node_id,
                &effective_taints,
                &mut events_to_publish,
                &mut reconcile_notices,
            )?;

            dispatches = Self::schedule_pending_in_tx(&tx, &mut events_to_publish)?;

            // Also re-emit dispatches for any activations already in `scheduled` phase assigned to `node_id`
            let scheduled_rows: Vec<(String, String)> = {
                let mut stmt = tx.prepare(
                    "SELECT activation_id, session_id FROM activations WHERE assigned_node = ?1 AND phase = 'scheduled' ORDER BY created_at ASC",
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
            for (act_id_str, sess_id_str) in scheduled_rows {
                if dispatches
                    .iter()
                    .any(|d| d.activation.metadata.id == act_id_str)
                {
                    continue;
                }
                let act_id = ActivationId::new(act_id_str);
                let sess_id = SessionId::new(sess_id_str);
                if let (Some(act), Some(sess)) = (
                    Self::load_activation_in_tx(&tx, &act_id)?,
                    Self::load_session_in_tx(&tx, &sess_id)?,
                ) {
                    let lease_epoch = act.status.lease_epoch;
                    let cluster_system_prompt = Self::load_cluster_system_prompt_in_tx(&tx)?;
                    let cluster_exts = Self::load_cluster_extensions_in_tx(&tx)?;
                    let effective_extensions = merge_extensions_for_activation(
                        &cluster_exts,
                        &node.mut_spec.extra_extensions,
                        &node.mut_spec.extension_overrides,
                        &sess.mut_spec.extensions,
                        &node.mut_spec.local_dev_extensions,
                    );
                    dispatches.push(ScheduledDispatch {
                        node_id: node_id.clone(),
                        session: sess,
                        activation: act,
                        lease_epoch,
                        cluster_system_prompt,
                        node: node.clone(),
                        effective_extensions,
                    });
                }
            }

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
}
