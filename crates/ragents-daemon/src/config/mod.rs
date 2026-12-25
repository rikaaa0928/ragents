mod loader;
mod merge_and_models;

pub use merge_and_models::{ensure_builtin_path_whitelist, extract_model_ids_from_v1_models_json};

use ragents_protocol::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum DaemonConfigError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("toml parse error: {0}")]
    Toml(#[from] toml::de::Error),
    #[error("validation error: {0}")]
    Validation(#[from] ProtocolValidationError),
    #[error("no models configured on daemon node '{0}'")]
    NoModelsConfigured(String),
    #[error(
        "requested model '{model}' is not supported on node '{node_id}' (supported: {supported:?})"
    )]
    UnsupportedModel {
        node_id: String,
        model: String,
        supported: Vec<String>,
    },
    #[error("missing api_key for model '{0}'")]
    MissingApiKey(String),
    #[error(
        "workspace_path '{workspace_path}' is not under any allowed workspace directory on node '{node_id}' (allowed: {allowed:?})"
    )]
    DisallowedWorkspacePath {
        node_id: String,
        workspace_path: String,
        allowed: Vec<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalModelConfig {
    pub base_url: String,
    #[serde(default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub api_key_env: Option<String>,
    #[serde(default)]
    pub extra_headers: BTreeMap<String, String>,
    #[serde(default)]
    pub default_temperature: Option<f64>,
    #[serde(default)]
    pub default_max_output_tokens: Option<i32>,
}

impl LocalModelConfig {
    pub fn resolve_api_key(&self, model_name: &str) -> Result<String, DaemonConfigError> {
        if let Some(ref key) = self.api_key {
            if !key.trim().is_empty() {
                return Ok(key.clone());
            }
        }
        if let Some(ref env_var) = self.api_key_env {
            if let Ok(val) = std::env::var(env_var) {
                if !val.trim().is_empty() {
                    return Ok(val);
                }
            }
        }
        if let Ok(val) = std::env::var("RAGENTS_API_KEY") {
            if !val.trim().is_empty() {
                return Ok(val);
            }
        }
        Err(DaemonConfigError::MissingApiKey(model_name.to_string()))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutorMode {
    #[default]
    Subprocess,
    InProcess,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParallelSecurityCeiling {
    #[serde(default = "default_true_flag")]
    pub require_distinct_node_id: bool,
    #[serde(default = "default_true_flag")]
    pub require_taint: bool,
    #[serde(default = "default_true_flag")]
    pub protect_main_config_dir: bool,
    #[serde(default)]
    pub max_concurrent_runners_limit: Option<u32>,
    #[serde(default)]
    pub allowed_workspace_roots: Vec<PathBuf>,
    #[serde(default)]
    pub enforced_file_read_deny: Vec<String>,
    #[serde(default)]
    pub enforced_file_write_deny: Vec<String>,
    #[serde(default)]
    pub enforced_command_work_dir_deny: Vec<String>,
    #[serde(default)]
    pub enforced_http_hosts_deny: Vec<String>,
    #[serde(default)]
    pub enforce_deny_on_ask: Option<bool>,
}

impl Default for ParallelSecurityCeiling {
    fn default() -> Self {
        Self {
            require_distinct_node_id: true,
            require_taint: true,
            protect_main_config_dir: true,
            max_concurrent_runners_limit: None,
            allowed_workspace_roots: Vec::new(),
            enforced_file_read_deny: Vec::new(),
            enforced_file_write_deny: Vec::new(),
            enforced_command_work_dir_deny: Vec::new(),
            enforced_http_hosts_deny: Vec::new(),
            enforce_deny_on_ask: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParallelDaemonConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub trusted_roots: Vec<PathBuf>,
    #[serde(default = "default_parallel_max_daemons")]
    pub max_daemons: usize,
    #[serde(default)]
    pub control_socket: Option<PathBuf>,
    #[serde(default)]
    pub security: ParallelSecurityCeiling,
    #[serde(default)]
    pub inherit_env: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default = "default_true_flag")]
    pub isolate_home: bool,
    #[serde(default = "default_true_flag")]
    pub preserve_toolchain_env: bool,
    #[serde(default = "default_true_flag")]
    pub inherit_apiserver_auth: bool,
    #[serde(default)]
    pub autostart_profiles: Vec<String>,
}

impl Default for ParallelDaemonConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            trusted_roots: Vec::new(),
            max_daemons: default_parallel_max_daemons(),
            control_socket: None,
            security: ParallelSecurityCeiling::default(),
            inherit_env: Vec::new(),
            env: BTreeMap::new(),
            isolate_home: true,
            preserve_toolchain_env: true,
            inherit_apiserver_auth: true,
            autostart_profiles: Vec::new(),
        }
    }
}

impl ParallelDaemonConfig {
    pub fn is_default(&self) -> bool {
        self == &Self::default()
    }

    pub fn effective_trusted_roots(&self) -> Vec<PathBuf> {
        if self.trusted_roots.is_empty() {
            vec![default_parallel_root()]
        } else {
            self.trusted_roots.iter().map(|p| expand_tilde(p)).collect()
        }
    }

    pub fn effective_control_socket(&self) -> PathBuf {
        if let Some(ref sock) = self.control_socket {
            return expand_tilde(sock);
        }
        let candidate = default_config_dir().join("parallel-supervisor.sock");
        if candidate.to_string_lossy().len() <= 100 {
            candidate
        } else {
            std::env::temp_dir().join("ragents-parallel-supervisor.sock")
        }
    }
}

pub const DEFAULT_MAX_TOOL_CALLS_PER_TURN: usize = 10;

pub(super) fn default_true_flag() -> bool {
    true
}

pub(super) fn default_parallel_max_daemons() -> usize {
    8
}

pub(super) fn default_max_tool_calls_per_turn() -> usize {
    DEFAULT_MAX_TOOL_CALLS_PER_TURN
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DaemonConfig {
    pub node_id: NodeId,
    #[serde(default = "default_server_url")]
    pub server_url: String,
    #[serde(default)]
    pub auth_token: Option<String>,
    #[serde(default)]
    pub executor_mode: ExecutorMode,
    #[serde(default = "default_max_concurrent_runners")]
    pub max_concurrent_runners: u32,
    #[serde(default)]
    pub max_turns: Option<usize>,
    /// Maximum tool calls allowed in a single LLM response (`0` = unlimited, default: `10`).
    #[serde(default = "default_max_tool_calls_per_turn")]
    pub max_tool_calls_per_turn: usize,
    #[serde(default = "default_system_prompt")]
    pub default_system_prompt: String,
    #[serde(default)]
    pub default_model: Option<String>,
    #[serde(default = "default_temp_root")]
    pub temp_root_dir: PathBuf,
    /// Directory where daemon caches content-addressed extension blobs (`blobs/<sha256>.wasm`).
    /// Defaults to relative `"extensions"`, resolved against the directory containing `daemon.toml`.
    #[serde(default = "default_extensions_dir")]
    pub extensions_dir: PathBuf,
    /// Maximum number of recent inactive cached versions retained per extension ID during GC (default: 3).
    /// Active activations and currently desired cluster/node specs are never evicted.
    #[serde(default = "default_max_cached_extension_versions")]
    pub max_cached_extension_versions: usize,
    /// Allowed parent directories for Pinned session `workspace_path` (e.g. `["/a/b/c", "/a/b/d"]`).
    /// `/tmp` (and system temp dir) is always included by default.
    #[serde(default = "default_allowed_workspace_dirs")]
    pub allowed_workspace_dirs: Vec<PathBuf>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
    /// Kubernetes-style taints reported by this node (`base_taints` on `NodeSpec`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub taints: Vec<Taint>,
    /// Automatically query local provider `/v1/models` endpoint(s) to discover node-local models,
    /// using explicitly configured `models` entries as supplements/overrides (default: `true`).
    #[serde(default = "default_auto_discover_models")]
    pub auto_discover_models: bool,
    /// Inherit cluster-wide models and provider credentials from `api-server` (default: `true`).
    #[serde(default = "default_use_cluster_models")]
    pub use_cluster_models: bool,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub models: BTreeMap<String, LocalModelConfig>,
    #[serde(default)]
    pub default_permissions: PermissionPolicyLayer,
    /// Supervisor configuration for managing isolated `process`-mode parallel daemon profiles.
    #[serde(default, skip_serializing_if = "ParallelDaemonConfig::is_default")]
    pub parallel: ParallelDaemonConfig,
}

pub(super) fn default_server_url() -> String {
    "http://127.0.0.1:8080".to_string()
}

pub(super) fn default_max_concurrent_runners() -> u32 {
    4
}

pub(super) fn default_system_prompt() -> String {
    "You are a helpful AI assistant managed by ragents.".to_string()
}

pub(super) fn default_temp_root() -> PathBuf {
    std::env::temp_dir().join("ragents")
}

pub fn host_home_dir() -> Option<PathBuf> {
    std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .or_else(dirs::home_dir)
}

pub fn expand_tilde_str(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed == "~" {
        return host_home_dir()
            .map(|h| h.to_string_lossy().into_owned())
            .unwrap_or_else(|| trimmed.to_string());
    }
    if let Some(rest) = trimmed.strip_prefix("~/") {
        if let Some(home) = host_home_dir() {
            return home.join(rest).to_string_lossy().into_owned();
        }
    }
    trimmed.to_string()
}

pub fn expand_tilde(path: &Path) -> PathBuf {
    PathBuf::from(expand_tilde_str(&path.to_string_lossy()))
}

pub fn default_config_dir() -> PathBuf {
    if let Ok(env_dir) = std::env::var("RAGENTS_CONFIG_DIR") {
        let trimmed = env_dir.trim();
        if !trimmed.is_empty() {
            return expand_tilde(Path::new(trimmed));
        }
    }
    if let Ok(xdg) = std::env::var("XDG_CONFIG_HOME") {
        let trimmed = xdg.trim();
        if !trimmed.is_empty() {
            return Path::new(trimmed).join("ragents");
        }
    }
    if let Some(home) = host_home_dir() {
        return home.join(".config/ragents");
    }
    PathBuf::from("/etc/ragents")
}

pub fn default_parallel_root() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_CONFIG_HOME") {
        let trimmed = xdg.trim();
        if !trimmed.is_empty() {
            return Path::new(trimmed).join("ragents-daemon");
        }
    }
    if let Some(home) = host_home_dir() {
        return home.join(".config/ragents-daemon");
    }
    PathBuf::from("/etc/ragents-daemon")
}

pub fn resolve_default_daemon_config_path() -> Option<PathBuf> {
    if let Ok(env_cfg) = std::env::var("RAGENTS_DAEMON_CONFIG") {
        let trimmed = env_cfg.trim();
        if !trimmed.is_empty() {
            return Some(expand_tilde(Path::new(trimmed)));
        }
    }
    let user_cfg = default_config_dir().join("daemon.toml");
    if user_cfg.is_file() {
        return Some(user_cfg);
    }
    let etc_cfg = PathBuf::from("/etc/ragents/daemon.toml");
    if etc_cfg.is_file() {
        return Some(etc_cfg);
    }
    None
}

pub fn default_extensions_dir() -> PathBuf {
    if let Ok(env_dir) = std::env::var("RAGENTS_EXTENSIONS_DIR") {
        let trimmed = env_dir.trim();
        if !trimmed.is_empty() {
            return expand_tilde(Path::new(trimmed));
        }
    }
    PathBuf::from("extensions")
}

pub fn default_max_cached_extension_versions() -> usize {
    3
}

pub fn default_allowed_workspace_dirs() -> Vec<PathBuf> {
    vec![ragents_protocol::normalize_and_resolve_workspace_path(
        Path::new("/tmp"),
    )]
}

pub fn parse_workspace_dirs_csv(raw: &str) -> Vec<PathBuf> {
    let mut dirs = default_allowed_workspace_dirs();
    for part in raw.split(',') {
        let trimmed = part.trim();
        if !trimmed.is_empty() {
            let p = ragents_protocol::normalize_and_resolve_workspace_path(Path::new(trimmed));
            if !dirs.contains(&p) {
                dirs.push(p);
            }
        }
    }
    dirs
}

pub(super) fn ensure_default_tmp_in_allowed_dirs(dirs: &mut Vec<PathBuf>) {
    let mut normalized = Vec::with_capacity(dirs.len() + 1);
    for d in default_allowed_workspace_dirs() {
        if !normalized.contains(&d) {
            normalized.push(d);
        }
    }
    for d in dirs.drain(..) {
        let resolved = ragents_protocol::normalize_and_resolve_workspace_path(&d);
        if !normalized.contains(&resolved) {
            normalized.push(resolved);
        }
    }
    *dirs = normalized;
}

pub(super) fn default_auto_discover_models() -> bool {
    true
}

pub(super) fn default_use_cluster_models() -> bool {
    true
}
