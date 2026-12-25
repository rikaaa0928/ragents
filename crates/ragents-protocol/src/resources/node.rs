use super::{
    default_true, ClusterExtensionSpec, ClusterInterceptorSpec, ExecutorMode,
    LocalDevExtensionSpec, NodeExtensionOverride, NodeExtensionStatus, NodeInterceptorOverride,
    ObjectMeta, PermissionPolicyLayer, Taint,
};
use crate::ids::NodeId;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::PathBuf;

fn default_max_concurrent_runners() -> u32 {
    4
}

fn default_max_tool_calls_per_turn() -> usize {
    10
}

fn default_max_cached_extension_versions() -> usize {
    3
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Node {
    pub metadata: ObjectMeta,
    pub spec: NodeSpec,
    #[serde(default)]
    pub mut_spec: NodeMutSpec,
    pub status: NodeStatus,
}

/// Static + local-baseline node configuration owned by `daemon.toml`.
/// Externally immutable via REST API; refreshed on every Daemon `RegisterNode` (restart/reconnect).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeSpec {
    #[serde(default)]
    pub executor_mode: ExecutorMode,
    #[serde(default)]
    pub temp_root_dir: PathBuf,
    #[serde(default)]
    pub extensions_dir: PathBuf,
    #[serde(default)]
    pub parallel_enabled: bool,
    /// Daemon-reported node labels (synced from `daemon.toml` on restart; merged with `metadata.labels`)
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
    /// Daemon-reported base Node-level environment System Prompt
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_prompt: Option<String>,
    /// Daemon-reported base permission policy
    #[serde(default)]
    pub base_permissions: PermissionPolicyLayer,
    /// Daemon-reported base taints
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub base_taints: Vec<Taint>,
    /// Node-local OpenResponses model names configured/discovered on this daemon
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub local_models: Vec<String>,
    /// Optional node-local default model configured in `daemon.toml`
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_default_model: Option<String>,
    /// Whether this node falls back to cluster models configured on `api-server`
    #[serde(default = "default_true")]
    pub use_cluster_models: bool,
    /// Baseline concurrent activation limit configured in `daemon.toml`
    #[serde(default = "default_max_concurrent_runners")]
    pub max_concurrent_runners: u32,
    /// Baseline per-activation turn cap configured in `daemon.toml` (`None` = unlimited)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_turns: Option<usize>,
    /// Baseline per-turn tool-call cap configured in `daemon.toml` (`0` = unlimited)
    #[serde(default = "default_max_tool_calls_per_turn")]
    pub max_tool_calls_per_turn: usize,
    /// Baseline allowed parent directories for Pinned session `workspace_path`
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_workspace_dirs: Vec<String>,
    /// Baseline number of inactive cached extension versions retained per extension ID
    #[serde(default = "default_max_cached_extension_versions")]
    pub max_cached_extension_versions: usize,
}

impl Default for NodeSpec {
    fn default() -> Self {
        Self {
            executor_mode: ExecutorMode::Subprocess,
            temp_root_dir: PathBuf::new(),
            extensions_dir: PathBuf::new(),
            parallel_enabled: false,
            labels: BTreeMap::new(),
            node_prompt: None,
            base_permissions: PermissionPolicyLayer::default(),
            base_taints: Vec::new(),
            local_models: Vec::new(),
            local_default_model: None,
            use_cluster_models: true,
            max_concurrent_runners: default_max_concurrent_runners(),
            max_turns: None,
            max_tool_calls_per_turn: default_max_tool_calls_per_turn(),
            allowed_workspace_dirs: Vec::new(),
            max_cached_extension_versions: default_max_cached_extension_versions(),
        }
    }
}

/// Externally editable & hot-updatable Node overrides/grants persisted on `api-server`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct NodeMutSpec {
    #[serde(default)]
    pub unschedulable: bool,
    /// Control-plane override for Node-level environment System Prompt
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_prompt_override: Option<String>,
    /// Control-plane incremental node-wide permission grants (merged over `spec.base_permissions`)
    #[serde(default)]
    pub granted_permissions: PermissionPolicyLayer,
    /// Workspace-scoped permission policies keyed by normalized `workspace_path`
    #[serde(default)]
    pub workspace_permissions: BTreeMap<String, PermissionPolicyLayer>,
    /// Control-plane taints (merged with `spec.base_taints`)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub taints: Vec<Taint>,
    /// Tier 2 incremental extension overrides for this node
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extension_overrides: Vec<NodeExtensionOverride>,
    /// Node-specific extensions installed exclusively on this node
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_extensions: Vec<ClusterExtensionSpec>,
    /// Tier 2 incremental interceptor overrides for this node
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub interceptor_overrides: Vec<NodeInterceptorOverride>,
    /// Node-specific interceptors
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_interceptors: Vec<ClusterInterceptorSpec>,
    /// Ephemeral local hot-debug extensions attached to this node
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub local_dev_extensions: Vec<LocalDevExtensionSpec>,
    /// Hot override for `spec.max_concurrent_runners`
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_runners: Option<u32>,
    /// Hot override for `spec.max_turns` (`Some(0)` forces unlimited; `None` inherits `spec.max_turns`)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_turns: Option<usize>,
    /// Hot override for `spec.max_tool_calls_per_turn`
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tool_calls_per_turn: Option<usize>,
    /// Hot override for `spec.allowed_workspace_dirs`
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_workspace_dirs: Option<Vec<String>>,
    /// Hot override for `spec.max_cached_extension_versions`
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_cached_extension_versions: Option<usize>,
    /// Hot override for default model on this node
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_model: Option<String>,
    /// Hot override for `spec.use_cluster_models`
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub use_cluster_models: Option<bool>,
}

pub fn compute_effective_node_labels(
    spec: &NodeSpec,
    meta: &ObjectMeta,
) -> BTreeMap<String, String> {
    let mut merged = spec.labels.clone();
    for (k, v) in &meta.labels {
        merged.insert(k.clone(), v.clone());
    }
    merged
}

pub fn compute_effective_node_prompt(spec: &NodeSpec, mut_spec: &NodeMutSpec) -> String {
    mut_spec
        .node_prompt_override
        .clone()
        .or_else(|| spec.node_prompt.clone())
        .unwrap_or_default()
}

pub fn compute_effective_node_permissions(
    spec: &NodeSpec,
    mut_spec: &NodeMutSpec,
) -> PermissionPolicyLayer {
    let mut merged = spec.base_permissions.clone();
    merged.merge_from(&mut_spec.granted_permissions);
    merged.prune_redundant();
    merged
}

pub fn compute_effective_node_taints(spec: &NodeSpec, mut_spec: &NodeMutSpec) -> Vec<Taint> {
    let mut merged = Vec::with_capacity(spec.base_taints.len() + mut_spec.taints.len());
    for t in spec.base_taints.iter().chain(mut_spec.taints.iter()) {
        if !merged.contains(t) {
            merged.push(t.clone());
        }
    }
    merged
}

pub fn merge_node_supported_models(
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

impl NodeStatus {
    /// Recomputes all merged configuration fields in `NodeStatus` from `metadata` + `spec` + `mut_spec`
    /// plus cluster-wide model state, preserving live telemetry (`phase`, `hostname`, `active_runners`, etc.).
    pub fn apply_merged_config(
        &mut self,
        meta: &ObjectMeta,
        spec: &NodeSpec,
        mut_spec: &NodeMutSpec,
        cluster_models: &[String],
        cluster_default_model: Option<&str>,
    ) {
        let effective_use_cluster = mut_spec
            .use_cluster_models
            .unwrap_or(spec.use_cluster_models);
        self.effective_labels = compute_effective_node_labels(spec, meta);
        self.effective_node_prompt = compute_effective_node_prompt(spec, mut_spec);
        self.effective_permissions = compute_effective_node_permissions(spec, mut_spec);
        self.effective_taints = compute_effective_node_taints(spec, mut_spec);
        self.local_models = spec.local_models.clone();
        self.use_cluster_models = effective_use_cluster;
        self.supported_models =
            merge_node_supported_models(&spec.local_models, effective_use_cluster, cluster_models);
        self.default_model = mut_spec
            .default_model
            .clone()
            .or_else(|| spec.local_default_model.clone())
            .or_else(|| {
                if effective_use_cluster {
                    cluster_default_model.map(str::to_string)
                } else {
                    None
                }
            });
        self.allowed_workspace_dirs = mut_spec
            .allowed_workspace_dirs
            .clone()
            .unwrap_or_else(|| spec.allowed_workspace_dirs.clone());
        self.max_concurrent_runners = mut_spec
            .max_concurrent_runners
            .unwrap_or(spec.max_concurrent_runners)
            .max(1);
        self.max_turns = match mut_spec.max_turns {
            Some(0) => None,
            Some(n) => Some(n),
            None => spec.max_turns.filter(|&n| n > 0),
        };
        self.max_tool_calls_per_turn = mut_spec
            .max_tool_calls_per_turn
            .unwrap_or(spec.max_tool_calls_per_turn);
        self.max_cached_extension_versions = mut_spec
            .max_cached_extension_versions
            .unwrap_or(spec.max_cached_extension_versions);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodePhase {
    Ready,
    NotReady,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClusterModelSource {
    Cluster,
    NodeLocal,
    ClusterAndNodeLocal,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterModelInfo {
    pub id: String,
    pub source: ClusterModelSource,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub available_on_nodes: Vec<NodeId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capabilities: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owned_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_temperature: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_max_output_tokens: Option<i32>,
    #[serde(default)]
    pub is_default: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ClusterModelsResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_model: Option<String>,
    #[serde(default)]
    pub models: Vec<ClusterModelInfo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_refreshed_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

/// Resolved OpenResponses provider credentials/settings sent by `api-server` to `agent-daemon`
/// strictly over the authenticated `DaemonTunnel`. Never stored in `SessionSpec`, `ConfigRevision`,
/// or returned to browser clients.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResolvedModelProvider {
    pub model_id: String,
    pub base_url: String,
    pub api_key: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub extra_headers: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_temperature: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_max_output_tokens: Option<i32>,
}

/// Externally immutable final effective Node state + runtime telemetry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeStatus {
    pub phase: NodePhase,
    pub hostname: String,
    pub os: String,
    pub arch: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub effective_labels: BTreeMap<String, String>,
    #[serde(default)]
    pub local_models: Vec<String>,
    #[serde(default = "default_true")]
    pub use_cluster_models: bool,
    #[serde(default)]
    pub supported_models: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_model: Option<String>,
    #[serde(default)]
    pub installed_extensions: Vec<NodeExtensionStatus>,
    #[serde(default)]
    pub allowed_workspace_dirs: Vec<String>,
    #[serde(default)]
    pub effective_node_prompt: String,
    #[serde(default)]
    pub effective_permissions: PermissionPolicyLayer,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub effective_taints: Vec<Taint>,
    pub max_concurrent_runners: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_turns: Option<usize>,
    #[serde(default = "default_max_tool_calls_per_turn")]
    pub max_tool_calls_per_turn: usize,
    #[serde(default = "default_max_cached_extension_versions")]
    pub max_cached_extension_versions: usize,
    pub active_runners: u32,
    pub last_heartbeat_at: DateTime<Utc>,
    pub lease_expires_at: DateTime<Utc>,
}

/// Lexically normalizes `.` and `..` components on an absolute path and resolves symlinks
/// on the longest existing ancestor prefix (e.g. `/tmp` -> `/private/tmp` on macOS)
/// while preserving any not-yet-created subdirectory suffix.
pub fn normalize_and_resolve_workspace_path(path: &std::path::Path) -> std::path::PathBuf {
    use std::path::{Component, PathBuf};
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("/"))
            .join(path)
    };

    let mut normalized = PathBuf::new();
    for comp in abs.components() {
        match comp {
            Component::Prefix(p) => normalized.push(p.as_os_str()),
            Component::RootDir => normalized.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            Component::Normal(c) => normalized.push(c),
        }
    }

    let mut existing = normalized.as_path();
    let mut suffix_parts = Vec::new();
    while !existing.exists() {
        if let Some(name) = existing.file_name() {
            suffix_parts.push(name.to_os_string());
        }
        match existing.parent() {
            Some(p) if p != existing => existing = p,
            _ => break,
        }
    }
    let mut base = std::fs::canonicalize(existing).unwrap_or_else(|_| existing.to_path_buf());
    for part in suffix_parts.into_iter().rev() {
        base.push(part);
    }
    base
}

fn strip_macos_private_tmp(p: &std::path::Path) -> std::path::PathBuf {
    if let Ok(rest) = p.strip_prefix("/private/tmp") {
        if rest.as_os_str().is_empty() {
            std::path::PathBuf::from("/tmp")
        } else {
            std::path::Path::new("/tmp").join(rest)
        }
    } else {
        p.to_path_buf()
    }
}

/// Returns `true` if `workspace_path` is equal to or a subdirectory of at least one entry in `allowed_dirs`.
pub fn is_workspace_path_allowed(
    workspace_path: &std::path::Path,
    allowed_dirs: &[impl AsRef<std::path::Path>],
) -> bool {
    let resolved_ws = normalize_and_resolve_workspace_path(workspace_path);
    let alt_ws = strip_macos_private_tmp(&resolved_ws);
    for dir in allowed_dirs {
        let resolved_dir = normalize_and_resolve_workspace_path(dir.as_ref());
        let alt_dir = strip_macos_private_tmp(&resolved_dir);
        if resolved_ws.starts_with(&resolved_dir) || alt_ws.starts_with(&alt_dir) {
            return true;
        }
    }
    false
}
