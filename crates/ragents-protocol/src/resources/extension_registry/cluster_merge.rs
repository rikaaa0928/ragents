use super::id_version::{CanonicalExtensionId, SemVer};
use super::manifest_repo::{default_wit_version, ExtensionKind};
use crate::extensions::{DaemonHookKind, ExtensionFailPolicy};
use crate::resources::{default_true, empty_json_object, ProtocolValidationError};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::path::PathBuf;

// ============================================================================
// 3-Tier Cluster / Node / Session Extension & Interceptor Specs (API-Server SSOT)
// ============================================================================

/// Tier 1 (Cluster-wide full definition, version-pinned before persistence).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterExtensionSpec {
    pub id: CanonicalExtensionId,
    #[serde(default)]
    pub kind: ExtensionKind,
    pub version: SemVer,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_track: Option<String>,
    pub wasm_url: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mirrors: Vec<String>,
    pub sha256: String,
    #[serde(default = "default_wit_version")]
    pub wit_version: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "empty_json_object")]
    pub config: serde_json::Value,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_dirs: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub filter_env: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "driver", rename_all = "snake_case")]
pub enum ClusterInterceptorDriver {
    Wasm {
        extension_id: CanonicalExtensionId,
        version: SemVer,
        wasm_url: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        mirrors: Vec<String>,
        sha256: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        allowed_dirs: Vec<PathBuf>,
    },
    Webhook {
        endpoint: String,
    },
}

/// Tier 1 / Tier 2 Interceptor specification stored centrally on `api-server`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterInterceptorSpec {
    pub id: String,
    #[serde(flatten)]
    pub driver: ClusterInterceptorDriver,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hooks: Vec<DaemonHookKind>,
    #[serde(default = "default_interceptor_priority")]
    pub priority: i32,
    #[serde(default = "default_interceptor_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default)]
    pub fail_policy: ExtensionFailPolicy,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "empty_json_object")]
    pub config: serde_json::Value,
}

fn default_interceptor_priority() -> i32 {
    100
}

fn default_interceptor_timeout_ms() -> u64 {
    2000
}

/// Tier 2 (Node-level incremental override stored in `NodeMutSpec` on `api-server`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeExtensionOverride {
    pub id: CanonicalExtensionId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_patch: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_allowed_dirs: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_filter_env: Vec<String>,
}

/// Tier 2 (Node-level interceptor override stored in `NodeMutSpec` on `api-server`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeInterceptorOverride {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_patch: Option<serde_json::Value>,
}

/// Ephemeral local hot-debug extension directory attached by an administrator/developer
/// on a `NodeMutSpec`. Never exposed to or editable by agents.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LocalDevExtensionSpec {
    pub id: CanonicalExtensionId,
    pub dir: PathBuf,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "empty_json_object")]
    pub config: serde_json::Value,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_dirs: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub filter_env: Vec<String>,
}

impl LocalDevExtensionSpec {
    pub fn validate(&self) -> Result<(), ProtocolValidationError> {
        if !self.id.is_local_dev() {
            return Err(ProtocolValidationError::InvalidExtensionId(format!(
                "local dev extension '{}' must use 'local:<name>'",
                self.id
            )));
        }
        if self.dir.as_os_str().is_empty() {
            return Err(ProtocolValidationError::InvalidExtensionId(format!(
                "local dev extension '{}' directory cannot be empty",
                self.id
            )));
        }
        Ok(())
    }
}

/// Tier 3 (Session/Agent incremental override stored in `SessionMutSpec`).
/// Physically excludes `path`, `allowed_dirs`, `filter_env`, `interceptors`, and `permissions`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionExtensionOverride {
    pub id: CanonicalExtensionId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_patch: Option<serde_json::Value>,
}

impl SessionExtensionOverride {
    pub fn new(id: CanonicalExtensionId) -> Self {
        Self {
            id,
            enabled: None,
            config_patch: None,
        }
    }

    pub fn with_enabled(mut self, enabled: bool) -> Self {
        self.enabled = Some(enabled);
        self
    }

    pub fn with_config_patch(mut self, patch: serde_json::Value) -> Self {
        self.config_patch = Some(patch);
        self
    }
}

// ============================================================================
// Merged Activation / Tunnel Artifacts & Node Cache Status
// ============================================================================

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ExtensionArtifactSource {
    Remote {
        version: SemVer,
        wasm_url: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        mirrors: Vec<String>,
        sha256: String,
    },
    LocalDev {
        dir: PathBuf,
    },
}

/// Real-time merged extension specification computed by `api-server` and dispatched in
/// `DispatchActivation` to `ragents-daemon`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EffectiveExtensionSpec {
    pub id: CanonicalExtensionId,
    pub source: ExtensionArtifactSource,
    pub enabled: bool,
    #[serde(default = "empty_json_object")]
    pub config: serde_json::Value,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_dirs: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub filter_env: Vec<String>,
}

/// Artifact reference pushed to `ragents-daemon` for background pre-download and cache GC.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedExtensionArtifact {
    pub id: CanonicalExtensionId,
    #[serde(default)]
    pub kind: ExtensionKind,
    pub version: SemVer,
    pub wasm_url: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mirrors: Vec<String>,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResolvedInterceptorSpec {
    pub id: String,
    #[serde(flatten)]
    pub driver: ClusterInterceptorDriver,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hooks: Vec<DaemonHookKind>,
    pub priority: i32,
    pub timeout_ms: u64,
    pub fail_policy: ExtensionFailPolicy,
    pub enabled: bool,
    #[serde(default = "empty_json_object")]
    pub config: serde_json::Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeExtensionState {
    Ready,
    Downloading,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeExtensionStatus {
    pub id: CanonicalExtensionId,
    pub version: String,
    pub sha256: String,
    pub state: NodeExtensionState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Public sanitized view of a cluster extension returned by `GET /api/v1/extensions`
/// (omits privileged `allowed_dirs` / `filter_env`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterExtensionPublicInfo {
    pub id: CanonicalExtensionId,
    pub kind: ExtensionKind,
    pub version: SemVer,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_track: Option<String>,
    pub enabled: bool,
    #[serde(default = "empty_json_object")]
    pub config: serde_json::Value,
}

// ============================================================================
// RFC 7396 JSON Merge Patch & 3-Tier Merging / Validation Engine
// ============================================================================

/// Applies an RFC 7396 JSON Merge Patch onto `target`.
pub fn json_merge_patch(target: &mut serde_json::Value, patch: &serde_json::Value) {
    match patch {
        serde_json::Value::Object(patch_map) => {
            if !target.is_object() {
                *target = serde_json::Value::Object(serde_json::Map::new());
            }
            if let Some(target_map) = target.as_object_mut() {
                for (k, v) in patch_map {
                    if v.is_null() {
                        target_map.remove(k);
                    } else {
                        let entry = target_map
                            .entry(k.clone())
                            .or_insert(serde_json::Value::Null);
                        json_merge_patch(entry, v);
                    }
                }
            }
        }
        other => {
            *target = other.clone();
        }
    }
}

#[derive(Debug, Clone)]
struct BaseMergedExtension {
    spec: ClusterExtensionSpec,
}

fn build_cluster_plus_node_extensions(
    cluster: &[ClusterExtensionSpec],
    node_extra: &[ClusterExtensionSpec],
    node_overrides: &[NodeExtensionOverride],
) -> Vec<BaseMergedExtension> {
    let mut entries: Vec<BaseMergedExtension> = cluster
        .iter()
        .cloned()
        .map(|spec| BaseMergedExtension { spec })
        .collect();

    for extra in node_extra {
        if let Some(existing) = entries.iter_mut().find(|e| e.spec.id == extra.id) {
            existing.spec = extra.clone();
        } else {
            entries.push(BaseMergedExtension {
                spec: extra.clone(),
            });
        }
    }

    for ov in node_overrides {
        let Some(entry) = entries.iter_mut().find(|e| e.spec.id == ov.id) else {
            continue;
        };
        if let Some(en) = ov.enabled {
            entry.spec.enabled = en;
        }
        if let Some(ref patch) = ov.config_patch {
            json_merge_patch(&mut entry.spec.config, patch);
        }
        for d in &ov.extra_allowed_dirs {
            if !entry.spec.allowed_dirs.contains(d) {
                entry.spec.allowed_dirs.push(d.clone());
            }
        }
        for e in &ov.extra_filter_env {
            if !entry.spec.filter_env.contains(e) {
                entry.spec.filter_env.push(e.clone());
            }
        }
    }

    entries
}

/// Validates session-level (`SessionExtensionOverride`) entries:
/// 1) rejects duplicate extension IDs;
/// 2) rejects unknown extension IDs not installed on the cluster or target node
///    (including node-mounted `local_dev_extensions`).
pub fn validate_session_extension_overrides(
    cluster: &[ClusterExtensionSpec],
    node_extra: &[ClusterExtensionSpec],
    node_local_dev: &[LocalDevExtensionSpec],
    session_overrides: &[SessionExtensionOverride],
) -> Result<(), ProtocolValidationError> {
    let mut seen = BTreeSet::new();

    for ov in session_overrides {
        if !seen.insert(ov.id.clone()) {
            return Err(ProtocolValidationError::InvalidExtensionId(format!(
                "duplicate session extension override '{}'",
                ov.id
            )));
        }
        let exists = cluster.iter().any(|e| e.id == ov.id)
            || node_extra.iter().any(|e| e.id == ov.id)
            || node_local_dev.iter().any(|e| e.id == ov.id);
        if !exists {
            return Err(ProtocolValidationError::UnknownExtension(ov.id.to_string()));
        }
    }
    Ok(())
}

/// Merges Cluster (Tier 1) + Node (Tier 2, including Node `local_dev_extensions`) + Session (Tier 3)
/// overrides for a single `Activation`.
pub fn merge_extensions_for_activation(
    cluster: &[ClusterExtensionSpec],
    node_extra: &[ClusterExtensionSpec],
    node_overrides: &[NodeExtensionOverride],
    session_overrides: &[SessionExtensionOverride],
    node_local_dev: &[LocalDevExtensionSpec],
) -> Vec<EffectiveExtensionSpec> {
    let entries = build_cluster_plus_node_extensions(cluster, node_extra, node_overrides);

    let mut out: Vec<EffectiveExtensionSpec> = entries
        .into_iter()
        .map(|e| EffectiveExtensionSpec {
            id: e.spec.id,
            source: ExtensionArtifactSource::Remote {
                version: e.spec.version,
                wasm_url: e.spec.wasm_url,
                mirrors: e.spec.mirrors,
                sha256: e.spec.sha256,
            },
            enabled: e.spec.enabled,
            config: e.spec.config,
            allowed_dirs: e.spec.allowed_dirs,
            filter_env: e.spec.filter_env,
        })
        .collect();

    for dev in node_local_dev {
        let spec = EffectiveExtensionSpec {
            id: dev.id.clone(),
            source: ExtensionArtifactSource::LocalDev {
                dir: dev.dir.clone(),
            },
            enabled: dev.enabled,
            config: dev.config.clone(),
            allowed_dirs: dev.allowed_dirs.clone(),
            filter_env: dev.filter_env.clone(),
        };
        if let Some(existing) = out.iter_mut().find(|e| e.id == spec.id) {
            *existing = spec;
        } else {
            out.push(spec);
        }
    }

    for ov in session_overrides {
        let Some(entry) = out.iter_mut().find(|e| e.id == ov.id) else {
            continue;
        };
        if let Some(en) = ov.enabled {
            entry.enabled = en;
        }
        if let Some(ref patch) = ov.config_patch {
            json_merge_patch(&mut entry.config, patch);
        }
    }

    out
}

/// Merges Cluster (Tier 1) + Node (Tier 2) interceptors for node registration.
/// Session/Agent layer is intentionally excluded from interceptors.
pub fn merge_interceptors_for_node(
    cluster: &[ClusterInterceptorSpec],
    node_extra: &[ClusterInterceptorSpec],
    node_overrides: &[NodeInterceptorOverride],
) -> Vec<ResolvedInterceptorSpec> {
    let mut list: Vec<ClusterInterceptorSpec> = cluster.to_vec();
    for extra in node_extra {
        if let Some(existing) = list.iter_mut().find(|i| i.id == extra.id) {
            *existing = extra.clone();
        } else {
            list.push(extra.clone());
        }
    }
    for ov in node_overrides {
        if let Some(item) = list.iter_mut().find(|i| i.id == ov.id) {
            if let Some(en) = ov.enabled {
                item.enabled = en;
            }
            if let Some(ref patch) = ov.config_patch {
                json_merge_patch(&mut item.config, patch);
            }
        }
    }
    let mut resolved: Vec<ResolvedInterceptorSpec> = list
        .into_iter()
        .filter(|i| i.enabled)
        .map(|i| ResolvedInterceptorSpec {
            id: i.id,
            driver: i.driver,
            hooks: i.hooks,
            priority: i.priority,
            timeout_ms: i.timeout_ms,
            fail_policy: i.fail_policy,
            enabled: i.enabled,
            config: i.config,
        })
        .collect();
    resolved.sort_by_key(|i| i.priority);
    resolved
}
