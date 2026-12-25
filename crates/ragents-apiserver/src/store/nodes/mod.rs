mod heartbeat_models;
mod lifecycle;

use super::{ScheduledDispatch, SqliteStore, StoreError};
use chrono::{Duration, Utc};
use ragents_protocol::*;
use rusqlite::{params, OptionalExtension};
use std::collections::BTreeMap;

pub(crate) fn merge_node_supported_models(
    local_models: &[String],
    use_cluster_models: bool,
    cluster_models: &[String],
) -> Vec<String> {
    let mut merged = Vec::new();
    for m in local_models {
        if !m.trim().is_empty() && !merged.iter().any(|x| x == m) {
            merged.push(m.clone());
        }
    }
    if use_cluster_models {
        for m in cluster_models {
            if !m.trim().is_empty() && !merged.iter().any(|x| x == m) {
                merged.push(m.clone());
            }
        }
    }
    merged
}

/// Grace period (5 minutes) after a node's heartbeat lease expires (`NodePhase::NotReady`)
/// before already-running activations (`Running` / `WaitingForInteraction` / `Cancelling`)
/// are forcefully marked `Interrupted`. If the node reconnects within this window and still
/// reports the activation in `running_activation_ids`, execution continues seamlessly.
pub const DEFAULT_RUNNING_ACTIVATION_GRACE_MS: u64 = 300_000;

impl SqliteStore {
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
        let mut default_dirs = vec!["/tmp".to_string()];
        let sys_tmp = std::env::temp_dir().to_string_lossy().to_string();
        if !default_dirs.contains(&sys_tmp) {
            default_dirs.push(sys_tmp);
        }
        self.register_node_with_workspace_dirs(
            node_id,
            hostname,
            os,
            arch,
            labels,
            supported_models,
            default_model,
            installed_extensions,
            default_dirs,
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
        if !node_id.is_safe_identifier() {
            return Err(StoreError::Validation(
                ProtocolValidationError::InvalidIdentifier(node_id.to_string()),
            ));
        }
        for taint in &taints {
            taint.validate()?;
        }

        let cluster_snap = self.get_cluster_models_snapshot();
        let supported_models =
            merge_node_supported_models(&local_models, use_cluster_models, &cluster_snap.model_ids);
        let effective_default_model = local_default_model.clone().or_else(|| {
            if use_cluster_models {
                cluster_snap.default_model.clone()
            } else {
                None
            }
        });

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

            let existing: Option<(String, String)> = tx
                .query_row(
                    "SELECT spec_json, status_json FROM nodes WHERE node_id = ?1",
                    params![node_id.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;

            // Refresh daemon-owned base configuration (`labels`, `node_prompt`, `base_permissions`, `base_taints`) on every registration
            // while preserving control-plane overrides (`node_prompt_override`), taints (`taints`), and interactive grants.
            let spec = match existing {
                Some((spec_json, _)) => {
                    let mut prev = serde_json::from_str::<NodeSpec>(&spec_json)?;
                    prev.labels = labels.clone();
                    prev.node_prompt = default_system_prompt;
                    prev.base_permissions = default_permissions;
                    prev.base_taints = taints;
                    prev
                }
                None => NodeSpec {
                    unschedulable: false,
                    labels: labels.clone(),
                    node_prompt: default_system_prompt,
                    node_prompt_override: None,
                    base_permissions: default_permissions,
                    granted_permissions: PermissionPolicyLayer::default(),
                    workspace_permissions: BTreeMap::new(),
                    base_taints: taints,
                    taints: Vec::new(),
                    extension_overrides: Vec::new(),
                    extra_extensions: Vec::new(),
                    interceptor_overrides: Vec::new(),
                    extra_interceptors: Vec::new(),
                    local_dev_extensions: Vec::new(),
                },
            };

            let mut meta = ObjectMeta::new(node_id.as_str(), rv);
            meta.labels = labels;

            let effective_node_prompt = spec.effective_node_prompt();
            let effective_permissions = spec.effective_permissions();
            let effective_taints = spec.effective_taints();

            let status = NodeStatus {
                phase: NodePhase::Ready,
                hostname,
                os,
                arch,
                local_models,
                local_default_model,
                use_cluster_models,
                supported_models,
                default_model: effective_default_model,
                installed_extensions,
                allowed_workspace_dirs,
                effective_node_prompt: effective_node_prompt.clone(),
                effective_permissions,
                effective_taints: effective_taints.clone(),
                max_concurrent_runners: max_concurrent_runners.max(1),
                active_runners: active_count,
                last_heartbeat_at: now,
                lease_expires_at: expires_at,
            };

            let node = Node {
                metadata: meta,
                spec,
                status,
            };

            tx.execute(
                "INSERT INTO nodes (node_id, resource_version, spec_json, status_json, lease_expires_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(node_id) DO UPDATE SET
                    resource_version = excluded.resource_version,
                    spec_json = excluded.spec_json,
                    status_json = excluded.status_json,
                    lease_expires_at = excluded.lease_expires_at",
                params![
                    node_id.as_str(),
                    rv.value() as i64,
                    serde_json::to_string(&node.spec)?,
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
            // (in case the daemon disconnected right before receiving `DispatchActivation`).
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
                        &node.spec.extra_extensions,
                        &node.spec.extension_overrides,
                        &sess.spec.extensions,
                        &node.spec.local_dev_extensions,
                        &sess.spec.local_dev_extensions,
                    );
                    dispatches.push(ScheduledDispatch {
                        node_id: node_id.clone(),
                        session: sess,
                        activation: act,
                        lease_epoch,
                        cluster_system_prompt,
                        node_spec: node.spec.clone(),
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
