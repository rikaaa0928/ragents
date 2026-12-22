use ragents_core::ModelEndpointConfig;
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
    pub enforce_strict_extensions_dir: bool,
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
            enforce_strict_extensions_dir: true,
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

fn default_true_flag() -> bool {
    true
}

fn default_parallel_max_daemons() -> usize {
    8
}

fn default_max_tool_calls_per_turn() -> usize {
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
    /// Directory containing node-installed WASM extensions (`ragent_<name>_extension.wasm` or `<name>.wasm`).
    /// Used to resolve `ExtensionSpec` entries that specify only `name` or a relative filename.
    #[serde(default = "default_extensions_dir")]
    pub extensions_dir: PathBuf,
    /// When `true`, resolve extensions strictly from `extensions_dir` (and node-configured `extensions`),
    /// disabling implicit fallbacks to `/etc/ragents/wasm` or `~/.config/ragents/wasm`.
    #[serde(default)]
    pub strict_extensions_dir: bool,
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
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extensions: Vec<ExtensionSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub interceptors: Vec<DaemonInterceptorSpec>,
    #[serde(default)]
    pub default_permissions: PermissionPolicyLayer,
    /// Supervisor configuration for managing isolated `process`-mode parallel daemon profiles.
    #[serde(default, skip_serializing_if = "ParallelDaemonConfig::is_default")]
    pub parallel: ParallelDaemonConfig,
}

fn default_server_url() -> String {
    "http://127.0.0.1:8080".to_string()
}

fn default_max_concurrent_runners() -> u32 {
    4
}

fn default_system_prompt() -> String {
    "You are a helpful AI assistant managed by ragents.".to_string()
}

fn default_temp_root() -> PathBuf {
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
    let etc_dir = PathBuf::from("/etc/ragents/wasm");
    if etc_dir.exists() {
        return etc_dir;
    }
    let user_dir = default_config_dir().join("wasm");
    if user_dir.exists() {
        return user_dir;
    }
    etc_dir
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

fn ensure_default_tmp_in_allowed_dirs(dirs: &mut Vec<PathBuf>) {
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

fn default_auto_discover_models() -> bool {
    true
}

fn default_use_cluster_models() -> bool {
    true
}

impl DaemonConfig {
    pub fn load_from_file(path: impl AsRef<Path>) -> Result<Self, DaemonConfigError> {
        Self::load_from_file_with_options(path, true)
    }

    pub fn load_from_file_raw(path: impl AsRef<Path>) -> Result<Self, DaemonConfigError> {
        Self::load_from_file_with_options(path, false)
    }

    fn load_from_file_with_options(
        path: impl AsRef<Path>,
        apply_env_overrides: bool,
    ) -> Result<Self, DaemonConfigError> {
        let path_ref = path.as_ref();
        let config_dir_base = path_ref
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map(|p| {
                if p.is_absolute() {
                    p.to_path_buf()
                } else {
                    std::env::current_dir()
                        .unwrap_or_else(|_| PathBuf::from("/"))
                        .join(p)
                }
            });
        let content = std::fs::read_to_string(path_ref)?;
        let raw_toml: toml::Value = toml::from_str(&content)?;
        let has_explicit_ext_dir = raw_toml.get("extensions_dir").is_some();
        let mut cfg: Self = toml::from_str(&content)?;
        for t in &cfg.taints {
            t.validate()?;
        }

        if apply_env_overrides {
            if let Ok(raw_cluster) = std::env::var("RAGENTS_USE_CLUSTER_MODELS") {
                match raw_cluster.trim().to_ascii_lowercase().as_str() {
                    "false" | "0" | "no" | "off" => cfg.use_cluster_models = false,
                    "true" | "1" | "yes" | "on" => cfg.use_cluster_models = true,
                    _ => {}
                }
            }
            if let Ok(env_base_url) = std::env::var("RAGENTS_BASE_URL") {
                if !env_base_url.trim().is_empty() {
                    for m in cfg.models.values_mut() {
                        if m.base_url.trim().is_empty() || m.base_url == "${RAGENTS_BASE_URL}" {
                            m.base_url = env_base_url.clone();
                        }
                    }
                    if !cfg.use_cluster_models {
                        if let Ok(env_model) = std::env::var("RAGENTS_MODEL") {
                            let trimmed = env_model.trim();
                            if !trimmed.is_empty() {
                                cfg.models.entry(trimmed.to_string()).or_insert_with(|| {
                                    LocalModelConfig {
                                        base_url: env_base_url.clone(),
                                        api_key: None,
                                        api_key_env: Some("RAGENTS_API_KEY".to_string()),
                                        extra_headers: BTreeMap::new(),
                                        default_temperature: None,
                                        default_max_output_tokens: None,
                                    }
                                });
                                if cfg.default_model.is_none() {
                                    cfg.default_model = Some(trimmed.to_string());
                                }
                            }
                        } else if cfg.models.is_empty() {
                            cfg.models.insert(
                                "gpt-4.1".to_string(),
                                LocalModelConfig {
                                    base_url: env_base_url.clone(),
                                    api_key: None,
                                    api_key_env: Some("RAGENTS_API_KEY".to_string()),
                                    extra_headers: BTreeMap::new(),
                                    default_temperature: None,
                                    default_max_output_tokens: None,
                                },
                            );
                        }
                    }
                }
            }
            if let Ok(raw_flag) = std::env::var("RAGENTS_AUTO_DISCOVER_MODELS") {
                match raw_flag.trim().to_ascii_lowercase().as_str() {
                    "false" | "0" | "no" | "off" => cfg.auto_discover_models = false,
                    "true" | "1" | "yes" | "on" => cfg.auto_discover_models = true,
                    _ => {}
                }
            }
            if let Ok(raw_dirs) = std::env::var("RAGENTS_ALLOWED_WORKSPACE_DIRS") {
                if !raw_dirs.trim().is_empty() {
                    cfg.allowed_workspace_dirs = parse_workspace_dirs_csv(&raw_dirs);
                }
            }
            if !has_explicit_ext_dir {
                if let Ok(ext_dir) = std::env::var("RAGENTS_EXTENSIONS_DIR") {
                    let trimmed = ext_dir.trim();
                    if !trimmed.is_empty() {
                        cfg.extensions_dir = PathBuf::from(trimmed);
                    }
                }
            }
            if let Ok(raw_max_tools) = std::env::var("RAGENTS_MAX_TOOL_CALLS_PER_TURN") {
                if let Ok(parsed) = raw_max_tools.trim().parse::<usize>() {
                    cfg.max_tool_calls_per_turn = parsed;
                }
            }
        }

        let resolve_against_cfg_dir = |p: PathBuf| -> PathBuf {
            let expanded = expand_tilde(&p);
            if expanded.is_absolute() {
                expanded
            } else if let Some(ref base) = config_dir_base {
                base.join(expanded)
            } else {
                expanded
            }
        };

        cfg.temp_root_dir = resolve_against_cfg_dir(cfg.temp_root_dir);
        cfg.extensions_dir = resolve_against_cfg_dir(cfg.extensions_dir);
        cfg.allowed_workspace_dirs = cfg
            .allowed_workspace_dirs
            .into_iter()
            .map(resolve_against_cfg_dir)
            .collect();
        cfg.parallel.trusted_roots = cfg
            .parallel
            .trusted_roots
            .into_iter()
            .map(resolve_against_cfg_dir)
            .collect();
        cfg.parallel.control_socket = cfg.parallel.control_socket.map(resolve_against_cfg_dir);
        cfg.parallel.security.allowed_workspace_roots = cfg
            .parallel
            .security
            .allowed_workspace_roots
            .into_iter()
            .map(resolve_against_cfg_dir)
            .collect();
        ensure_default_tmp_in_allowed_dirs(&mut cfg.allowed_workspace_dirs);
        Ok(cfg)
    }

    pub fn default_cluster(node_id: impl Into<NodeId>, server_url: impl Into<String>) -> Self {
        let allowed_workspace_dirs = std::env::var("RAGENTS_ALLOWED_WORKSPACE_DIRS")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(|s| parse_workspace_dirs_csv(&s))
            .unwrap_or_else(default_allowed_workspace_dirs);

        Self {
            node_id: node_id.into(),
            server_url: server_url.into(),
            auth_token: std::env::var("RAGENTS_AUTH_TOKEN").ok(),
            executor_mode: ExecutorMode::Subprocess,
            max_concurrent_runners: default_max_concurrent_runners(),
            max_turns: None,
            max_tool_calls_per_turn: default_max_tool_calls_per_turn(),
            default_system_prompt: default_system_prompt(),
            default_model: None,
            temp_root_dir: default_temp_root(),
            extensions_dir: default_extensions_dir(),
            strict_extensions_dir: false,
            allowed_workspace_dirs,
            labels: BTreeMap::new(),
            taints: Vec::new(),
            auto_discover_models: default_auto_discover_models(),
            use_cluster_models: true,
            models: BTreeMap::new(),
            extensions: Vec::new(),
            interceptors: Vec::new(),
            default_permissions: PermissionPolicyLayer::default(),
            parallel: ParallelDaemonConfig::default(),
        }
    }

    pub fn default_local(node_id: impl Into<NodeId>, server_url: impl Into<String>) -> Self {
        let base_url = std::env::var("RAGENTS_BASE_URL")
            .unwrap_or_else(|_| "http://127.0.0.1:8000/v1".to_string());
        let api_key =
            std::env::var("RAGENTS_API_KEY").unwrap_or_else(|_| "sk-placeholder".to_string());
        let model_name = std::env::var("RAGENTS_MODEL").unwrap_or_else(|_| "gpt-4.1".to_string());

        let mut models = BTreeMap::new();
        models.insert(
            model_name.clone(),
            LocalModelConfig {
                base_url,
                api_key: Some(api_key),
                api_key_env: None,
                extra_headers: BTreeMap::new(),
                default_temperature: None,
                default_max_output_tokens: None,
            },
        );

        let allowed_workspace_dirs = std::env::var("RAGENTS_ALLOWED_WORKSPACE_DIRS")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(|s| parse_workspace_dirs_csv(&s))
            .unwrap_or_else(default_allowed_workspace_dirs);

        Self {
            node_id: node_id.into(),
            server_url: server_url.into(),
            auth_token: std::env::var("RAGENTS_AUTH_TOKEN").ok(),
            executor_mode: ExecutorMode::Subprocess,
            max_concurrent_runners: default_max_concurrent_runners(),
            max_turns: None,
            max_tool_calls_per_turn: default_max_tool_calls_per_turn(),
            default_system_prompt: default_system_prompt(),
            default_model: Some(model_name),
            temp_root_dir: default_temp_root(),
            extensions_dir: default_extensions_dir(),
            strict_extensions_dir: false,
            allowed_workspace_dirs,
            labels: BTreeMap::new(),
            taints: Vec::new(),
            auto_discover_models: default_auto_discover_models(),
            use_cluster_models: true,
            models,
            extensions: Vec::new(),
            interceptors: Vec::new(),
            default_permissions: PermissionPolicyLayer::default(),
            parallel: ParallelDaemonConfig::default(),
        }
    }

    pub fn effective_max_tool_calls_per_turn(&self) -> Option<usize> {
        (self.max_tool_calls_per_turn > 0).then_some(self.max_tool_calls_per_turn)
    }

    pub fn effective_allowed_workspace_dirs(&self) -> Vec<PathBuf> {
        let mut dirs = self.allowed_workspace_dirs.clone();
        ensure_default_tmp_in_allowed_dirs(&mut dirs);
        dirs
    }

    pub fn effective_allowed_workspace_dir_strings(&self) -> Vec<String> {
        self.effective_allowed_workspace_dirs()
            .into_iter()
            .map(|p| p.to_string_lossy().to_string())
            .collect()
    }

    pub fn validate_workspace_path(&self, workspace_path: &Path) -> Result<(), DaemonConfigError> {
        let allowed = self.effective_allowed_workspace_dirs();
        if is_workspace_path_allowed(workspace_path, &allowed) {
            Ok(())
        } else {
            Err(DaemonConfigError::DisallowedWorkspacePath {
                node_id: self.node_id.to_string(),
                workspace_path: workspace_path.display().to_string(),
                allowed: self.effective_allowed_workspace_dir_strings(),
            })
        }
    }

    pub fn supported_models(&self) -> Vec<String> {
        self.models.keys().cloned().collect()
    }

    pub fn supported_models_with_discovered(
        &self,
        discovered: &BTreeMap<String, LocalModelConfig>,
    ) -> Vec<String> {
        let mut all: std::collections::BTreeSet<String> = self.models.keys().cloned().collect();
        for k in discovered.keys() {
            all.insert(k.clone());
        }
        all.into_iter().collect()
    }

    /// Queries `/v1/models` on each distinct provider `base_url` configured in `self.models`
    /// (or `RAGENTS_BASE_URL` if set) when `self.auto_discover_models` is `true`.
    /// Explicitly configured `self.models` entries always act as supplements/overrides.
    pub async fn discover_provider_models(&self) -> BTreeMap<String, LocalModelConfig> {
        let mut discovered = BTreeMap::new();
        if !self.auto_discover_models {
            return discovered;
        }

        let mut providers: BTreeMap<String, LocalModelConfig> = BTreeMap::new();
        for cfg in self.models.values() {
            let trimmed = cfg.base_url.trim().trim_end_matches('/').to_string();
            if trimmed.is_empty()
                || trimmed == "${RAGENTS_BASE_URL}"
                || trimmed.contains(".internal")
            {
                continue;
            }
            providers
                .entry(trimmed.clone())
                .or_insert_with(|| LocalModelConfig {
                    base_url: cfg.base_url.clone(),
                    api_key: cfg.api_key.clone(),
                    api_key_env: cfg.api_key_env.clone(),
                    extra_headers: cfg.extra_headers.clone(),
                    default_temperature: None,
                    default_max_output_tokens: None,
                });
        }

        if !self.use_cluster_models {
            if let Ok(env_base_url) = std::env::var("RAGENTS_BASE_URL") {
                let trimmed = env_base_url.trim().trim_end_matches('/').to_string();
                if !trimmed.is_empty() && !trimmed.contains(".internal") {
                    providers
                        .entry(trimmed)
                        .or_insert_with(|| LocalModelConfig {
                            base_url: env_base_url,
                            api_key: None,
                            api_key_env: Some("RAGENTS_API_KEY".to_string()),
                            extra_headers: BTreeMap::new(),
                            default_temperature: None,
                            default_max_output_tokens: None,
                        });
                }
            }
        }

        if providers.is_empty() {
            return discovered;
        }

        let http_client = match reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(3))
            .timeout(std::time::Duration::from_secs(6))
            .build()
        {
            Ok(c) => c,
            Err(_) => return discovered,
        };

        for (base_trimmed, template_cfg) in providers {
            let api_key = template_cfg.resolve_api_key("discovery").ok();
            let candidate_urls = if base_trimmed.ends_with("/v1") {
                vec![
                    format!("{base_trimmed}/models"),
                    format!("{base_trimmed}/v1/models"),
                ]
            } else {
                vec![
                    format!("{base_trimmed}/v1/models"),
                    format!("{base_trimmed}/models"),
                ]
            };

            for url in candidate_urls {
                let mut req = http_client.get(&url);
                if let Some(ref key) = api_key {
                    req = req.bearer_auth(key);
                }
                for (hk, hv) in &template_cfg.extra_headers {
                    req = req.header(hk, hv);
                }
                let Ok(resp) = req.send().await else {
                    continue;
                };
                if !resp.status().is_success() {
                    continue;
                }
                let Ok(json_val) = resp.json::<serde_json::Value>().await else {
                    continue;
                };
                let model_ids = extract_model_ids_from_v1_models_json(&json_val);
                if !model_ids.is_empty() {
                    for model_id in model_ids {
                        discovered
                            .entry(model_id)
                            .or_insert_with(|| template_cfg.clone());
                    }
                    break;
                }
            }
        }

        discovered
    }

    pub fn installed_extension_names(&self) -> Vec<String> {
        self.extensions
            .iter()
            .filter(|e| e.enabled)
            .map(|e| e.name.clone())
            .collect()
    }

    pub fn resolve_extension_wasm_path(&self, name_or_path: &str) -> PathBuf {
        let mut local_wasm_dirs: Vec<PathBuf> = vec![self.extensions_dir.clone()];
        if !self.strict_extensions_dir {
            for ext in &self.extensions {
                if !ext.path.trim().is_empty() {
                    if let Some(parent) = Path::new(&ext.path).parent() {
                        if !parent.as_os_str().is_empty()
                            && !local_wasm_dirs.contains(&parent.to_path_buf())
                        {
                            local_wasm_dirs.push(parent.to_path_buf());
                        }
                    }
                }
            }
            let etc_dir = PathBuf::from("/etc/ragents/wasm");
            if !local_wasm_dirs.contains(&etc_dir) {
                local_wasm_dirs.push(etc_dir);
            }
            if let Some(home) = host_home_dir() {
                let user_dir = home.join(".config/ragents/wasm");
                if !local_wasm_dirs.contains(&user_dir) {
                    local_wasm_dirs.push(user_dir);
                }
            }
        }

        let trimmed = name_or_path.trim();
        if !self.strict_extensions_dir
            && !trimmed.is_empty()
            && Path::new(trimmed).is_absolute()
            && Path::new(trimmed).exists()
        {
            return PathBuf::from(trimmed);
        }

        if let Some(found) = self
            .extensions
            .iter()
            .find(|e| e.name == trimmed && !e.path.trim().is_empty() && Path::new(&e.path).exists())
        {
            return PathBuf::from(&found.path);
        }

        let clean_name = trimmed
            .trim_end_matches(".wasm")
            .trim_start_matches("ragent_")
            .trim_end_matches("_extension");

        let mut candidate_names: Vec<String> = Vec::new();
        if !trimmed.is_empty() {
            if let Some(fname) = Path::new(trimmed).file_name() {
                candidate_names.push(fname.to_string_lossy().to_string());
            }
        }
        let std_name = format!("ragent_{clean_name}_extension.wasm");
        if !candidate_names.contains(&std_name) {
            candidate_names.push(std_name.clone());
        }
        let short_name = format!("{clean_name}.wasm");
        if !candidate_names.contains(&short_name) {
            candidate_names.push(short_name);
        }

        for dir in &local_wasm_dirs {
            for fname in &candidate_names {
                let direct = dir.join(fname);
                if direct.exists() {
                    return direct;
                }
                let nested = dir
                    .join(clean_name)
                    .join("target/wasm32-wasip2/release")
                    .join(fname);
                if nested.exists() {
                    return nested;
                }
            }
        }

        if !trimmed.is_empty() && Path::new(trimmed).is_absolute() {
            PathBuf::from(trimmed)
        } else {
            self.extensions_dir.join(std_name)
        }
    }

    /// Merges node-level defaults with `SessionSpec` and `ActivationSpec` to produce:
    /// 1. Content-addressed `ConfigRevision` (without secrets)
    /// 2. Content-addressed `PermissionSnapshot`
    /// 3. Node-local `ModelEndpointConfig` (`base_url` + `api_key`)
    pub fn merge_for_activation(
        &self,
        session: &Session,
        activation: &Activation,
    ) -> Result<(ConfigRevision, PermissionSnapshot, ModelEndpointConfig), DaemonConfigError> {
        self.merge_for_activation_with_discovered(&BTreeMap::new(), session, activation)
    }

    pub fn merge_for_activation_with_discovered(
        &self,
        discovered: &BTreeMap<String, LocalModelConfig>,
        session: &Session,
        activation: &Activation,
    ) -> Result<(ConfigRevision, PermissionSnapshot, ModelEndpointConfig), DaemonConfigError> {
        self.merge_for_activation_with_context(
            discovered,
            "",
            &NodeSpec::default(),
            session,
            activation,
        )
    }

    pub fn merge_for_activation_with_context(
        &self,
        discovered: &BTreeMap<String, LocalModelConfig>,
        cluster_system_prompt: &str,
        node_spec: &NodeSpec,
        session: &Session,
        activation: &Activation,
    ) -> Result<(ConfigRevision, PermissionSnapshot, ModelEndpointConfig), DaemonConfigError> {
        self.merge_for_activation_with_cluster_context(
            discovered,
            cluster_system_prompt,
            node_spec,
            None,
            None,
            session,
            activation,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn merge_for_activation_with_cluster_context(
        &self,
        discovered: &BTreeMap<String, LocalModelConfig>,
        cluster_system_prompt: &str,
        node_spec: &NodeSpec,
        cluster_default_model: Option<&str>,
        cluster_model_provider: Option<&ResolvedModelProvider>,
        session: &Session,
        activation: &Activation,
    ) -> Result<(ConfigRevision, PermissionSnapshot, ModelEndpointConfig), DaemonConfigError> {
        if let SchedulingMode::Pinned { workspace_path, .. } = &session.spec.scheduling {
            self.validate_workspace_path(workspace_path)?;
        }

        let requested_model_name = activation
            .spec
            .model_override
            .as_ref()
            .map(|m| m.name.clone())
            .or_else(|| session.spec.model.as_ref().map(|m| m.name.clone()))
            .or_else(|| self.default_model.clone())
            .or_else(|| {
                if self.use_cluster_models {
                    cluster_default_model.map(str::to_string)
                } else {
                    None
                }
            })
            .or_else(|| self.models.keys().next().cloned())
            .or_else(|| discovered.keys().next().cloned())
            .or_else(|| {
                if self.use_cluster_models {
                    cluster_model_provider.map(|p| p.model_id.clone())
                } else {
                    None
                }
            })
            .ok_or_else(|| DaemonConfigError::NoModelsConfigured(self.node_id.to_string()))?;

        // Explicitly configured local `self.models` takes priority over discovered local models,
        // which take priority over cluster-provided OpenResponses settings from `api-server`.
        let (endpoint, model_default_temperature, model_default_max_output_tokens) =
            if let Some(local_model) = self
                .models
                .get(&requested_model_name)
                .or_else(|| discovered.get(&requested_model_name))
            {
                let api_key = local_model.resolve_api_key(&requested_model_name)?;
                (
                    ModelEndpointConfig {
                        base_url: local_model.base_url.clone(),
                        api_key,
                        extra_headers: local_model.extra_headers.clone(),
                    },
                    local_model.default_temperature,
                    local_model.default_max_output_tokens,
                )
            } else if self.use_cluster_models {
                if let Some(cluster_provider) =
                    cluster_model_provider.filter(|p| p.model_id == requested_model_name)
                {
                    (
                        ModelEndpointConfig {
                            base_url: cluster_provider.base_url.clone(),
                            api_key: cluster_provider.api_key.clone(),
                            extra_headers: cluster_provider.extra_headers.clone(),
                        },
                        cluster_provider.default_temperature,
                        cluster_provider.default_max_output_tokens,
                    )
                } else {
                    return Err(DaemonConfigError::UnsupportedModel {
                        node_id: self.node_id.to_string(),
                        model: requested_model_name,
                        supported: self.supported_models_with_discovered(discovered),
                    });
                }
            } else {
                return Err(DaemonConfigError::UnsupportedModel {
                    node_id: self.node_id.to_string(),
                    model: requested_model_name,
                    supported: self.supported_models_with_discovered(discovered),
                });
            };

        let temperature = activation
            .spec
            .model_override
            .as_ref()
            .and_then(|m| m.temperature)
            .or_else(|| session.spec.model.as_ref().and_then(|m| m.temperature))
            .or(model_default_temperature);

        let max_output_tokens = activation
            .spec
            .model_override
            .as_ref()
            .and_then(|m| m.max_output_tokens)
            .or_else(|| {
                session
                    .spec
                    .model
                    .as_ref()
                    .and_then(|m| m.max_output_tokens)
            })
            .or(model_default_max_output_tokens);

        let reasoning = activation
            .spec
            .model_override
            .as_ref()
            .and_then(|m| m.reasoning.clone())
            .or_else(|| {
                session
                    .spec
                    .model
                    .as_ref()
                    .and_then(|m| m.reasoning.clone())
            });

        let built_in_tools = activation
            .spec
            .model_override
            .as_ref()
            .filter(|m| !m.built_in_tools.is_empty())
            .map(|m| m.built_in_tools.clone())
            .or_else(|| {
                session
                    .spec
                    .model
                    .as_ref()
                    .map(|m| m.built_in_tools.clone())
            })
            .unwrap_or_default();

        let effective_model = ModelRequestSpec {
            name: requested_model_name,
            temperature,
            max_output_tokens,
            reasoning,
            built_in_tools,
        };

        let effective_np = node_spec.effective_node_prompt();
        let node_prompt = if !effective_np.is_empty()
            || node_spec.node_prompt.is_some()
            || node_spec.node_prompt_override.is_some()
        {
            effective_np
        } else {
            self.default_system_prompt.clone()
        };
        let client_prompt = session.spec.system_prompt.clone().unwrap_or_default();
        let prompt_parts = PromptParts {
            system_prompt: cluster_system_prompt.to_string(),
            node_prompt,
            client_prompt,
            extension_prompts: BTreeMap::new(),
        };
        let effective_system_prompt = prompt_parts.assemble();

        // Merge daemon extensions with session extensions (session overrides by name,
        // while resolving extension names or relative/non-existent paths against `self.extensions_dir`).
        let mut local_wasm_dirs: Vec<PathBuf> = vec![self.extensions_dir.clone()];
        if !self.strict_extensions_dir {
            for ext in &self.extensions {
                if !ext.path.trim().is_empty() {
                    if let Some(parent) = Path::new(&ext.path).parent() {
                        if !parent.as_os_str().is_empty()
                            && !local_wasm_dirs.contains(&parent.to_path_buf())
                        {
                            local_wasm_dirs.push(parent.to_path_buf());
                        }
                    }
                }
            }
            let etc_dir = PathBuf::from("/etc/ragents/wasm");
            if !local_wasm_dirs.contains(&etc_dir) {
                local_wasm_dirs.push(etc_dir);
            }
            if let Some(home) = host_home_dir() {
                let user_dir = home.join(".config/ragents/wasm");
                if !local_wasm_dirs.contains(&user_dir) {
                    local_wasm_dirs.push(user_dir);
                }
            }
        }

        let resolve_wasm_path = |ext: &ExtensionSpec, allow_explicit_abs: bool| -> String {
            let trimmed = ext.path.trim();
            if allow_explicit_abs
                && !trimmed.is_empty()
                && Path::new(trimmed).is_absolute()
                && Path::new(trimmed).exists()
            {
                return trimmed.to_string();
            }
            let mut candidate_names: Vec<String> = Vec::new();
            if !trimmed.is_empty() {
                if let Some(fname) = Path::new(trimmed).file_name() {
                    candidate_names.push(fname.to_string_lossy().to_string());
                }
            }
            let std_name = format!("ragent_{}_extension.wasm", ext.name);
            if !candidate_names.contains(&std_name) {
                candidate_names.push(std_name.clone());
            }
            let short_name = format!("{}.wasm", ext.name);
            if !candidate_names.contains(&short_name) {
                candidate_names.push(short_name);
            }

            for dir in &local_wasm_dirs {
                for fname in &candidate_names {
                    let direct = dir.join(fname);
                    if direct.exists() {
                        return direct.to_string_lossy().to_string();
                    }
                    let nested = dir
                        .join(&ext.name)
                        .join("target/wasm32-wasip2/release")
                        .join(fname);
                    if nested.exists() {
                        return nested.to_string_lossy().to_string();
                    }
                }
            }

            if allow_explicit_abs && !trimmed.is_empty() {
                trimmed.to_string()
            } else {
                self.extensions_dir
                    .join(std_name)
                    .to_string_lossy()
                    .to_string()
            }
        };

        let mut ext_map: BTreeMap<String, ExtensionSpec> = BTreeMap::new();
        for ext in &self.extensions {
            let mut resolved = ext.clone();
            resolved.path = resolve_wasm_path(&resolved, true);
            ext_map.insert(resolved.name.clone(), resolved);
        }
        for ext in &session.spec.extensions {
            let mut merged = ext.clone();
            let mut matched_daemon_ext = false;
            if let Some(existing) = ext_map.get(&ext.name) {
                matched_daemon_ext = true;
                for dir in &existing.allowed_dirs {
                    if !merged.allowed_dirs.contains(dir) {
                        merged.allowed_dirs.push(dir.clone());
                    }
                }
                for env_pat in &existing.filter_env {
                    if !merged.filter_env.contains(env_pat) {
                        merged.filter_env.push(env_pat.clone());
                    }
                }
                let is_empty_cfg = merged.config.is_null()
                    || merged
                        .config
                        .as_object()
                        .map(|o| o.is_empty())
                        .unwrap_or(false);
                if is_empty_cfg && !existing.config.is_null() {
                    merged.config = existing.config.clone();
                }
                if (merged.path.trim().is_empty() || !Path::new(&merged.path).exists())
                    && !existing.path.trim().is_empty()
                    && Path::new(&existing.path).exists()
                {
                    merged.path = existing.path.clone();
                }
            }
            let had_explicit_path = !merged.path.trim().is_empty();
            let allow_abs = !self.strict_extensions_dir || matched_daemon_ext;
            merged.path = resolve_wasm_path(&merged, allow_abs);
            if !had_explicit_path && !Path::new(&merged.path).exists() {
                merged.enabled = false;
            }
            ext_map.insert(merged.name.clone(), merged);
        }
        let effective_extensions: Vec<ExtensionSpec> = ext_map.into_values().collect();

        let mut base_node_permissions = self.default_permissions.clone();
        base_node_permissions.merge_from(&node_spec.effective_permissions());
        if let SchedulingMode::Pinned { workspace_path, .. } = &session.spec.scheduling {
            let raw_key = workspace_path.to_string_lossy().into_owned();
            let norm_key = normalize_and_resolve_workspace_path(workspace_path)
                .to_string_lossy()
                .into_owned();
            if let Some(ws_pol) = node_spec.workspace_permissions.get(&raw_key) {
                base_node_permissions.merge_from(ws_pol);
            }
            if norm_key != raw_key {
                if let Some(ws_pol) = node_spec.workspace_permissions.get(&norm_key) {
                    base_node_permissions.merge_from(ws_pol);
                }
            }
        }
        base_node_permissions.merge_from(&session.spec.permissions);
        let mut effective_permissions = base_node_permissions;
        ensure_builtin_path_whitelist(&mut effective_permissions);
        for ext in &effective_extensions {
            if ext.enabled && !ext.allowed_dirs.is_empty() {
                let fr = effective_permissions
                    .file_read
                    .get_or_insert_with(|| RuleSet {
                        deny: None,
                        allow: Some(Vec::new()),
                        default: None,
                    });
                let allow_list = fr.allow.get_or_insert_with(Vec::new);
                for dir in &ext.allowed_dirs {
                    if !allow_list.contains(dir) {
                        allow_list.push(dir.clone());
                    }
                }
            }
        }
        effective_permissions.prune_redundant();

        let config_rev = ConfigRevision::new_merged_with_parts(
            prompt_parts,
            effective_system_prompt,
            effective_model,
            effective_extensions,
            Vec::new(),
        );
        let perm_snap = PermissionSnapshot::from_effective_policy(effective_permissions);

        Ok((config_rev, perm_snap, endpoint))
    }
}

/// Ensures `command_work_dir`, `file_read`, and `file_write` always include the session's
/// working directory (`"."`) in their default allowlist.
pub fn ensure_builtin_path_whitelist(policy: &mut PermissionPolicyLayer) {
    for slot in [
        &mut policy.file_read,
        &mut policy.file_write,
        &mut policy.command_work_dir,
    ] {
        let rules = slot.get_or_insert_with(|| RuleSet {
            deny: None,
            allow: Some(Vec::new()),
            default: Some(DefaultPermissionDecision::Ask),
        });
        let allow_list = rules.allow.get_or_insert_with(Vec::new);
        if !allow_list.iter().any(|p| p == "*") {
            for builtin in ["."] {
                if !allow_list.iter().any(|p| p == builtin) {
                    allow_list.push(builtin.to_string());
                }
            }
        }
    }
}

pub fn extract_model_ids_from_v1_models_json(val: &serde_json::Value) -> Vec<String> {
    let mut ids = Vec::new();
    let arr_opt = val
        .get("data")
        .and_then(|v| v.as_array())
        .or_else(|| val.get("models").and_then(|v| v.as_array()))
        .or_else(|| val.as_array());

    if let Some(arr) = arr_opt {
        for item in arr {
            let maybe_id = item
                .get("id")
                .and_then(|v| v.as_str())
                .or_else(|| item.get("name").and_then(|v| v.as_str()))
                .or_else(|| item.as_str());
            if let Some(raw_id) = maybe_id {
                let trimmed = raw_id.trim();
                if !trimmed.is_empty() && !ids.iter().any(|x| x == trimmed) {
                    ids.push(trimmed.to_string());
                }
            }
        }
    }
    ids
}
