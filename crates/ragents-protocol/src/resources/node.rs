use super::{
    default_true, ClusterExtensionSpec, ClusterInterceptorSpec, LocalDevExtensionSpec,
    NodeExtensionOverride, NodeExtensionStatus, NodeInterceptorOverride, ObjectMeta,
    PermissionPolicyLayer, ProtocolValidationError,
};
use crate::ids::NodeId;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum TaintEffect {
    #[default]
    NoSchedule,
    PreferNoSchedule,
    NoExecute,
}

impl TaintEffect {
    pub fn parse_str(raw: &str) -> Option<Self> {
        let trimmed = raw.trim();
        if trimmed.eq_ignore_ascii_case("no_schedule") || trimmed.eq_ignore_ascii_case("noschedule")
        {
            Some(Self::NoSchedule)
        } else if trimmed.eq_ignore_ascii_case("prefer_no_schedule")
            || trimmed.eq_ignore_ascii_case("prefernoschedule")
        {
            Some(Self::PreferNoSchedule)
        } else if trimmed.eq_ignore_ascii_case("no_execute")
            || trimmed.eq_ignore_ascii_case("noexecute")
        {
            Some(Self::NoExecute)
        } else {
            None
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::NoSchedule => "no_schedule",
            Self::PreferNoSchedule => "prefer_no_schedule",
            Self::NoExecute => "no_execute",
        }
    }
}

impl fmt::Display for TaintEffect {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Taint {
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    #[serde(default)]
    pub effect: TaintEffect,
}

impl Taint {
    pub fn new(key: impl Into<String>, value: Option<String>, effect: TaintEffect) -> Self {
        Self {
            key: key.into(),
            value,
            effect,
        }
    }

    pub fn validate(&self) -> Result<(), ProtocolValidationError> {
        let k = self.key.trim();
        if k.is_empty() {
            return Err(ProtocolValidationError::InvalidTaint(
                "taint key must not be empty".to_string(),
            ));
        }
        if k.contains(':') || k.contains('=') || k.chars().any(|c| c.is_whitespace()) {
            return Err(ProtocolValidationError::InvalidTaint(format!(
                "taint key '{}' must not contain ':', '=' or whitespace",
                self.key
            )));
        }
        Ok(())
    }
}

impl fmt::Display for Taint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.value.as_deref() {
            Some(v) if !v.is_empty() => write!(f, "{}={}:{}", self.key, v, self.effect),
            _ => write!(f, "{}:{}", self.key, self.effect),
        }
    }
}

pub fn parse_taint_str(raw: &str) -> Result<Taint, ProtocolValidationError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ProtocolValidationError::InvalidTaint(
            "taint specification cannot be empty".to_string(),
        ));
    }
    let (lhs, effect) = match trimmed.rsplit_once(':') {
        Some((before, eff_str)) => {
            let eff = TaintEffect::parse_str(eff_str).ok_or_else(|| {
                ProtocolValidationError::InvalidTaint(format!(
                    "unknown taint effect '{eff_str}' (expected no_schedule, prefer_no_schedule, or no_execute)"
                ))
            })?;
            (before, eff)
        }
        None => (trimmed, TaintEffect::NoSchedule),
    };
    let (key, value) = match lhs.split_once('=') {
        Some((k, v)) => (
            k.trim().to_string(),
            if v.trim().is_empty() {
                None
            } else {
                Some(v.trim().to_string())
            },
        ),
        None => (lhs.trim().to_string(), None),
    };
    let taint = Taint { key, value, effect };
    taint.validate()?;
    Ok(taint)
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum TolerationOperator {
    #[default]
    Equal,
    Exists,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Toleration {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    #[serde(default)]
    pub operator: TolerationOperator,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effect: Option<TaintEffect>,
}

impl Toleration {
    pub fn exists_all() -> Self {
        Self {
            key: None,
            operator: TolerationOperator::Exists,
            value: None,
            effect: None,
        }
    }

    pub fn validate(&self) -> Result<(), ProtocolValidationError> {
        match self.operator {
            TolerationOperator::Equal => {
                if self.key.as_deref().is_none_or(|k| k.trim().is_empty()) {
                    return Err(ProtocolValidationError::InvalidToleration(
                        "toleration with operator 'equal' requires a non-empty key".to_string(),
                    ));
                }
            }
            TolerationOperator::Exists => {
                if self.value.as_deref().is_some_and(|v| !v.is_empty()) {
                    return Err(ProtocolValidationError::InvalidToleration(
                        "toleration with operator 'exists' must not specify a value".to_string(),
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn matches(&self, taint: &Taint) -> bool {
        if let Some(expected_effect) = self.effect {
            if expected_effect != taint.effect {
                return false;
            }
        }
        match self.operator {
            TolerationOperator::Exists => match self.key.as_deref() {
                None => true,
                Some(k) if k.trim().is_empty() => true,
                Some(k) => k == taint.key,
            },
            TolerationOperator::Equal => {
                self.key.as_deref() == Some(taint.key.as_str())
                    && self.value.as_deref().unwrap_or("") == taint.value.as_deref().unwrap_or("")
            }
        }
    }
}

impl fmt::Display for Toleration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.operator {
            TolerationOperator::Exists => match self.key.as_deref().filter(|k| !k.is_empty()) {
                Some(k) => write!(f, "{k}:exists")?,
                None => write!(f, "*")?,
            },
            TolerationOperator::Equal => {
                let k = self.key.as_deref().unwrap_or("");
                match self.value.as_deref() {
                    Some(v) if !v.is_empty() => write!(f, "{k}={v}")?,
                    _ => write!(f, "{k}")?,
                }
            }
        }
        if let Some(eff) = self.effect {
            write!(f, ":{eff}")?;
        }
        Ok(())
    }
}

pub fn parse_toleration_str(raw: &str) -> Result<Toleration, ProtocolValidationError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ProtocolValidationError::InvalidToleration(
            "toleration specification cannot be empty".to_string(),
        ));
    }
    let (lhs, effect) = if let Some((before, eff_str)) = trimmed.rsplit_once(':') {
        if let Some(eff) = TaintEffect::parse_str(eff_str) {
            (before.trim(), Some(eff))
        } else {
            (trimmed, None)
        }
    } else {
        (trimmed, None)
    };

    let tol = if lhs == "*" {
        Toleration {
            key: None,
            operator: TolerationOperator::Exists,
            value: None,
            effect,
        }
    } else if let Some((before_op, op_str)) = lhs.rsplit_once(':') {
        if op_str.trim().eq_ignore_ascii_case("exists") {
            let k = before_op.trim();
            if k.is_empty() || k == "*" {
                Toleration {
                    key: None,
                    operator: TolerationOperator::Exists,
                    value: None,
                    effect,
                }
            } else {
                Toleration {
                    key: Some(k.to_string()),
                    operator: TolerationOperator::Exists,
                    value: None,
                    effect,
                }
            }
        } else {
            return Err(ProtocolValidationError::InvalidToleration(format!(
                "invalid toleration segment '{op_str}' in '{raw}'"
            )));
        }
    } else if let Some((k, v)) = lhs.split_once('=') {
        Toleration {
            key: Some(k.trim().to_string()),
            operator: TolerationOperator::Equal,
            value: if v.trim().is_empty() {
                None
            } else {
                Some(v.trim().to_string())
            },
            effect,
        }
    } else {
        Toleration {
            key: Some(lhs.to_string()),
            operator: TolerationOperator::Equal,
            value: None,
            effect,
        }
    };
    tol.validate()?;
    Ok(tol)
}

pub fn untolerated_taints<'a>(taints: &'a [Taint], tolerations: &[Toleration]) -> Vec<&'a Taint> {
    taints
        .iter()
        .filter(|taint| !tolerations.iter().any(|tol| tol.matches(taint)))
        .collect()
}

pub fn tolerates_all_blocking_taints(taints: &[Taint], tolerations: &[Toleration]) -> bool {
    !untolerated_taints(taints, tolerations)
        .into_iter()
        .any(|t| matches!(t.effect, TaintEffect::NoSchedule | TaintEffect::NoExecute))
}

pub fn tolerates_no_execute_taints(taints: &[Taint], tolerations: &[Toleration]) -> bool {
    !untolerated_taints(taints, tolerations)
        .into_iter()
        .any(|t| t.effect == TaintEffect::NoExecute)
}

pub fn untolerated_prefer_no_schedule_count(taints: &[Taint], tolerations: &[Toleration]) -> usize {
    untolerated_taints(taints, tolerations)
        .into_iter()
        .filter(|t| t.effect == TaintEffect::PreferNoSchedule)
        .count()
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Node {
    pub metadata: ObjectMeta,
    pub spec: NodeSpec,
    pub status: NodeStatus,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct NodeSpec {
    #[serde(default)]
    pub unschedulable: bool,
    /// Daemon-reported node labels (refreshed from `daemon.toml` on every `RegisterNode`)
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
    /// Daemon-reported base Node-level environment System Prompt (refreshed from `daemon.toml` on every `RegisterNode`)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_prompt: Option<String>,
    /// Optional Control-Plane override for Node-level environment System Prompt (persisted across daemon restarts)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_prompt_override: Option<String>,
    /// Daemon-reported base permission policy (refreshed from `daemon.toml` on every `RegisterNode`)
    #[serde(default)]
    pub base_permissions: PermissionPolicyLayer,
    /// Control-Plane incremental node-wide permission grants (updated via `AllowNode`, preserved across daemon restarts)
    #[serde(default)]
    pub granted_permissions: PermissionPolicyLayer,
    /// Workspace-scoped permission policies keyed by normalized `workspace_path` (updated via `AllowWorkspace`, preserved across daemon restarts)
    #[serde(default)]
    pub workspace_permissions: BTreeMap<String, PermissionPolicyLayer>,
    /// Daemon-reported base taints (refreshed from `daemon.toml` on every `RegisterNode`)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub base_taints: Vec<Taint>,
    /// Control-plane persisted taints (updated via `PATCH /api/v1/nodes/{node_id}`, preserved across daemon restarts)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub taints: Vec<Taint>,
    /// Tier 2 incremental extension overrides for this node (persisted on `api-server`)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extension_overrides: Vec<NodeExtensionOverride>,
    /// Node-specific extensions installed exclusively on this node (version-pinned on `api-server`)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_extensions: Vec<ClusterExtensionSpec>,
    /// Tier 2 incremental interceptor overrides for this node (persisted on `api-server`)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub interceptor_overrides: Vec<NodeInterceptorOverride>,
    /// Node-specific interceptors (e.g. local UDS webhook or node-only WASM interceptor)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_interceptors: Vec<ClusterInterceptorSpec>,
    /// Ephemeral local hot-debug extensions attached to this node
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub local_dev_extensions: Vec<LocalDevExtensionSpec>,
}

impl NodeSpec {
    /// Computes the effective node-level system prompt (`node_prompt_override` takes priority over `node_prompt`).
    pub fn effective_node_prompt(&self) -> String {
        self.node_prompt_override
            .clone()
            .or_else(|| self.node_prompt.clone())
            .unwrap_or_default()
    }

    /// Computes the merged node-level permission policy (`base_permissions` merged with `granted_permissions`).
    pub fn effective_permissions(&self) -> PermissionPolicyLayer {
        let mut merged = self.base_permissions.clone();
        merged.merge_from(&self.granted_permissions);
        merged.prune_redundant();
        merged
    }

    /// Computes the deduplicated union of daemon-reported `base_taints` and control-plane `taints`.
    pub fn effective_taints(&self) -> Vec<Taint> {
        let mut merged = Vec::with_capacity(self.base_taints.len() + self.taints.len());
        for t in self.base_taints.iter().chain(self.taints.iter()) {
            if !merged.contains(t) {
                merged.push(t.clone());
            }
        }
        merged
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeStatus {
    pub phase: NodePhase,
    pub hostname: String,
    pub os: String,
    pub arch: String,
    /// Node-local OpenResponses model names configured/discovered on this daemon
    #[serde(default)]
    pub local_models: Vec<String>,
    /// Optional node-local default model configured on this daemon
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_default_model: Option<String>,
    /// Whether this node falls back to cluster models configured on `api-server`
    #[serde(default = "default_true")]
    pub use_cluster_models: bool,
    /// Effective list of model names runnable on this node (`local_models` + cluster models if `use_cluster_models`)
    #[serde(default)]
    pub supported_models: Vec<String>,
    /// Effective default model on this node (`local_default_model`, or inherited cluster default when `use_cluster_models` is true)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_model: Option<String>,
    #[serde(default)]
    pub installed_extensions: Vec<NodeExtensionStatus>,
    /// Allowed parent directories for Pinned session `workspace_path` on this node (always includes `/tmp` by default)
    #[serde(default)]
    pub allowed_workspace_dirs: Vec<String>,
    /// Effective node-level environment System Prompt (merged from `NodeSpec`)
    #[serde(default)]
    pub effective_node_prompt: String,
    /// Effective node-wide permission policy (`base_permissions` merged with `granted_permissions`)
    #[serde(default)]
    pub effective_permissions: PermissionPolicyLayer,
    /// Effective active taints (`base_taints` merged with control-plane `taints`)
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub effective_taints: Vec<Taint>,
    pub max_concurrent_runners: u32,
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
