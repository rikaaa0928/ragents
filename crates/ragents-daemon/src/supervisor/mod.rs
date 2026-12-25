mod profile_prepare;
mod runtime;

pub use profile_prepare::{
    discover_parallel_profiles, prepare_effective_profile_config, resolve_trusted_profile_dir,
};
pub use runtime::{send_supervisor_request, ParallelSupervisor};

use crate::config::DaemonConfig;
use chrono::{DateTime, Utc};
use ragents_protocol::{NodeId, Taint};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::PathBuf;

pub(super) const BASELINE_SAFE_ENV_KEYS: &[&str] = &[
    "PATH",
    "USER",
    "LOGNAME",
    "SHELL",
    "TERM",
    "COLORTERM",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "LC_MESSAGES",
    "TZ",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
];

pub(super) const TOOLCHAIN_ENV_KEYS: &[&str] = &[
    "CARGO_HOME",
    "RUSTUP_HOME",
    "MISE_DATA_DIR",
    "MISE_CACHE_DIR",
    "MISE_CONFIG_DIR",
    "UV_PYTHON_INSTALL_DIR",
    "UV_CACHE_DIR",
    "GOPATH",
    "GOMODCACHE",
    "PNPM_HOME",
    "NPM_CONFIG_CACHE",
    "NVM_DIR",
    "HOMEBREW_PREFIX",
    "HOMEBREW_CELLAR",
    "HOMEBREW_REPOSITORY",
    "VIRTUAL_ENV",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ParallelRunState {
    Stopped,
    Running,
    Exited,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParallelProfileStatus {
    pub profile: String,
    pub profile_dir: PathBuf,
    pub config_path: PathBuf,
    pub node_id: Option<NodeId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub taints: Vec<Taint>,
    pub state: ParallelRunState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exited_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_path: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum SupervisorRequest {
    Status,
    List,
    Start { profile: String },
    Stop { profile: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SupervisorResponse {
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub main_node_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control_socket: Option<PathBuf>,
    #[serde(default)]
    pub trusted_roots: Vec<PathBuf>,
    #[serde(default)]
    pub max_daemons: usize,
    #[serde(default)]
    pub profiles: Vec<ParallelProfileStatus>,
}

#[derive(Debug, Clone)]
pub struct PreparedParallelProfile {
    pub profile: String,
    pub profile_dir: PathBuf,
    pub runtime_dir: PathBuf,
    pub effective_config_path: PathBuf,
    pub log_path: PathBuf,
    pub effective_config: DaemonConfig,
    pub env_map: BTreeMap<String, String>,
}

#[derive(Debug, Clone)]
pub struct DiscoveredProfile {
    pub profile: String,
    pub profile_dir: PathBuf,
    pub config_path: PathBuf,
}
