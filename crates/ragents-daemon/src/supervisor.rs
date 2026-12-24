use crate::config::{
    default_config_dir, expand_tilde, expand_tilde_str, host_home_dir, DaemonConfig,
};
use chrono::{DateTime, Utc};
use ragents_protocol::{
    normalize_and_resolve_workspace_path, NodeId, PermissionPolicyLayer, RuleSet, Taint,
    TaintEffect,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

const BASELINE_SAFE_ENV_KEYS: &[&str] = &[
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

const TOOLCHAIN_ENV_KEYS: &[&str] = &[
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

fn expand_policy_tilde_paths(policy: &mut PermissionPolicyLayer) {
    fn expand_slot(slot: &mut Option<RuleSet<String>>) {
        let Some(rs) = slot.as_mut() else {
            return;
        };
        if let Some(ref mut allow) = rs.allow {
            for item in allow.iter_mut() {
                if item == "~" || item.starts_with("~/") {
                    *item = expand_tilde_str(item);
                }
            }
        }
        if let Some(ref mut deny) = rs.deny {
            for item in deny.iter_mut() {
                if item == "~" || item.starts_with("~/") {
                    *item = expand_tilde_str(item);
                }
            }
        }
    }
    expand_slot(&mut policy.file_read);
    expand_slot(&mut policy.file_write);
    expand_slot(&mut policy.command_work_dir);
}

fn push_deny_rule(slot: &mut Option<RuleSet<String>>, rule: String) {
    let trimmed = rule.trim().to_string();
    if trimmed.is_empty() {
        return;
    }
    let rs = slot.get_or_insert_with(RuleSet::default);
    let deny = rs.deny.get_or_insert_with(Vec::new);
    if !deny.contains(&trimmed) {
        deny.push(trimmed);
    }
}

fn is_system_tmp_like(path: &Path) -> bool {
    let norm = normalize_and_resolve_workspace_path(path);
    let tmp = normalize_and_resolve_workspace_path(Path::new("/tmp"));
    let sys_tmp = normalize_and_resolve_workspace_path(&std::env::temp_dir());
    norm == tmp || norm == sys_tmp || path == Path::new("/tmp") || path == Path::new("/private/tmp")
}

fn resolve_profile_path(raw: &Path, profile_dir: &Path) -> PathBuf {
    let expanded = expand_tilde(raw);
    if expanded.is_absolute() {
        expanded
    } else {
        profile_dir.join(expanded)
    }
}

pub fn discover_parallel_profiles(main_cfg: &DaemonConfig) -> Vec<DiscoveredProfile> {
    let mut out = Vec::new();
    let mut seen_dirs = std::collections::HashSet::new();
    for root in main_cfg.parallel.effective_trusted_roots() {
        let Ok(canon_root) = std::fs::canonicalize(&root) else {
            continue;
        };
        let Ok(entries) = std::fs::read_dir(&canon_root) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(canon_dir) = std::fs::canonicalize(&path) else {
                continue;
            };
            if !canon_dir.is_dir() || canon_dir == canon_root || !canon_dir.starts_with(&canon_root)
            {
                continue;
            }
            let cfg_path = canon_dir.join("daemon.toml");
            if !cfg_path.is_file() {
                continue;
            }
            if !seen_dirs.insert(canon_dir.clone()) {
                continue;
            }
            let name = entry.file_name().to_string_lossy().into_owned();
            out.push(DiscoveredProfile {
                profile: name,
                profile_dir: canon_dir,
                config_path: cfg_path,
            });
        }
    }
    out.sort_by(|a, b| a.profile.cmp(&b.profile));
    out
}

pub fn resolve_trusted_profile_dir(
    main_cfg: &DaemonConfig,
    profile_arg: &str,
) -> Result<(String, PathBuf), String> {
    let trimmed = profile_arg.trim();
    if trimmed.is_empty() {
        return Err("profile name cannot be empty".to_string());
    }

    let mut canon_roots = Vec::new();
    for root in main_cfg.parallel.effective_trusted_roots() {
        if let Ok(c) = std::fs::canonicalize(&root) {
            if c.is_dir() {
                canon_roots.push(c);
            }
        }
    }
    if canon_roots.is_empty() {
        return Err(format!(
            "no existing trusted parallel roots found (configured: {:?})",
            main_cfg.parallel.effective_trusted_roots()
        ));
    }

    let is_path_arg = trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.starts_with('.')
        || trimmed.starts_with('~');
    if is_path_arg {
        let candidate = expand_tilde(Path::new(trimmed));
        let canon = std::fs::canonicalize(&candidate).map_err(|e| {
            format!(
                "parallel profile directory '{}' not accessible: {e}",
                candidate.display()
            )
        })?;
        let trusted = canon_roots
            .iter()
            .any(|root| canon != *root && canon.starts_with(root));
        if !trusted {
            return Err(format!(
                "parallel profile '{}' is outside trusted_roots {:?}",
                canon.display(),
                canon_roots
            ));
        }
        if !canon.join("daemon.toml").is_file() {
            return Err(format!(
                "parallel profile '{}' is missing daemon.toml",
                canon.display()
            ));
        }
        let name = canon
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| trimmed.to_string());
        return Ok((name, canon));
    }

    if trimmed == ".." {
        return Err("invalid profile name '..'".to_string());
    }

    for root in &canon_roots {
        let candidate = root.join(trimmed);
        if let Ok(canon) = std::fs::canonicalize(&candidate) {
            if canon != *root && canon.starts_with(root) && canon.join("daemon.toml").is_file() {
                return Ok((trimmed.to_string(), canon));
            }
        }
    }

    Err(format!(
        "parallel profile '{trimmed}' not found under trusted_roots {canon_roots:?}"
    ))
}

pub fn prepare_effective_profile_config(
    main_cfg: &DaemonConfig,
    profile_name: &str,
    profile_dir: &Path,
    active_sibling_node_ids: &[NodeId],
) -> Result<PreparedParallelProfile, String> {
    let config_path = profile_dir.join("daemon.toml");
    let raw_content = std::fs::read_to_string(&config_path)
        .map_err(|e| format!("failed to read {}: {e}", config_path.display()))?;
    let raw_toml: toml::Value = toml::from_str(&raw_content)
        .map_err(|e| format!("failed to parse {}: {e}", config_path.display()))?;

    let mut child = DaemonConfig::load_from_file_raw(&config_path)
        .map_err(|e| format!("failed to load {}: {e}", config_path.display()))?;

    // Inherit cluster connectivity and defaults when omitted from child profile TOML
    if raw_toml.get("server_url").is_none() {
        child.server_url = main_cfg.server_url.clone();
    }
    if raw_toml.get("auth_token").is_none() && main_cfg.parallel.inherit_apiserver_auth {
        child.auth_token = main_cfg.auth_token.clone();
    }

    let profile_tmp_default = profile_dir.join("tmp");
    let profile_ext_default = profile_dir.join("extensions");
    if raw_toml.get("temp_root_dir").is_none() {
        child.temp_root_dir = profile_tmp_default.clone();
    } else {
        child.temp_root_dir = resolve_profile_path(&child.temp_root_dir, profile_dir);
    }

    if raw_toml.get("extensions_dir").is_none() {
        child.extensions_dir = profile_ext_default;
    } else {
        child.extensions_dir = resolve_profile_path(&child.extensions_dir, profile_dir);
    }

    // Never allow child daemons to launch nested supervisors
    child.parallel = Default::default();

    let security = &main_cfg.parallel.security;
    if security.protect_main_config_dir {
        let norm_ext_dir = normalize_and_resolve_workspace_path(&child.extensions_dir);
        let norm_profile = normalize_and_resolve_workspace_path(profile_dir);
        let main_ext_norm = normalize_and_resolve_workspace_path(&main_cfg.extensions_dir);
        let main_cfg_norm = normalize_and_resolve_workspace_path(&default_config_dir());
        if !norm_ext_dir.starts_with(&norm_profile)
            || norm_ext_dir == main_ext_norm
            || norm_ext_dir.starts_with(&main_cfg_norm)
        {
            return Err(format!(
                "parallel profile '{}' extensions_dir '{}' must stay isolated inside profile directory '{}'",
                profile_name,
                child.extensions_dir.display(),
                profile_dir.display()
            ));
        }
    }
    if security.require_distinct_node_id {
        if child.node_id == main_cfg.node_id {
            return Err(format!(
                "parallel profile '{}' must use a distinct node_id (cannot match main node_id '{}')",
                profile_name, main_cfg.node_id
            ));
        }
        if active_sibling_node_ids.contains(&child.node_id) {
            return Err(format!(
                "parallel profile '{}' node_id '{}' collides with an already-running sibling profile",
                profile_name, child.node_id
            ));
        }
    }

    if security.require_taint
        && !child
            .taints
            .iter()
            .any(|t| matches!(t.effect, TaintEffect::NoSchedule | TaintEffect::NoExecute))
    {
        return Err(format!(
            "parallel profile '{}' must declare at least one no_schedule or no_execute taint",
            profile_name
        ));
    }

    if let Some(max_runners) = security.max_concurrent_runners_limit {
        child.max_concurrent_runners = child.max_concurrent_runners.min(max_runners.max(1));
    }

    let resolved_ws_dirs: Vec<PathBuf> = child
        .allowed_workspace_dirs
        .iter()
        .map(|d| resolve_profile_path(d, profile_dir))
        .collect();
    child.allowed_workspace_dirs = resolved_ws_dirs;

    if !security.allowed_workspace_roots.is_empty() {
        let canon_profile = normalize_and_resolve_workspace_path(profile_dir);
        let allowed_roots: Vec<PathBuf> = security
            .allowed_workspace_roots
            .iter()
            .map(|r| normalize_and_resolve_workspace_path(&expand_tilde(r)))
            .collect();
        for dir in &child.allowed_workspace_dirs {
            if is_system_tmp_like(dir) {
                continue;
            }
            let norm_dir = normalize_and_resolve_workspace_path(dir);
            let allowed = norm_dir.starts_with(&canon_profile)
                || allowed_roots.iter().any(|root| norm_dir.starts_with(root));
            if !allowed {
                return Err(format!(
                    "parallel profile '{}' allowed_workspace_dirs entry '{}' is outside allowed_workspace_roots {:?}",
                    profile_name,
                    dir.display(),
                    allowed_roots
                ));
            }
        }
    }

    // Pre-expand any `~/` entries in child policy against main host HOME before HOME is isolated
    expand_policy_tilde_paths(&mut child.default_permissions);

    let runtime_dir = profile_dir.join(".runtime");
    let effective_config_path = runtime_dir.join("effective-daemon.toml");
    let log_path = runtime_dir.join("daemon.log");

    if security.protect_main_config_dir {
        let main_cfg_dir = default_config_dir();
        let main_cfg_dir_str = main_cfg_dir.to_string_lossy().into_owned();
        push_deny_rule(
            &mut child.default_permissions.file_read,
            main_cfg_dir_str.clone(),
        );
        push_deny_rule(
            &mut child.default_permissions.file_write,
            main_cfg_dir_str.clone(),
        );
        push_deny_rule(
            &mut child.default_permissions.command_work_dir,
            main_cfg_dir_str,
        );

        if !is_system_tmp_like(&main_cfg.temp_root_dir)
            && !main_cfg.temp_root_dir.starts_with(&main_cfg_dir)
        {
            let main_tmp_str = main_cfg.temp_root_dir.to_string_lossy().into_owned();
            push_deny_rule(
                &mut child.default_permissions.file_read,
                main_tmp_str.clone(),
            );
            push_deny_rule(
                &mut child.default_permissions.file_write,
                main_tmp_str.clone(),
            );
            push_deny_rule(
                &mut child.default_permissions.command_work_dir,
                main_tmp_str,
            );
        }

        // Prevent parallel agents from modifying their own profile config or runtime ceiling file
        push_deny_rule(
            &mut child.default_permissions.file_write,
            config_path.to_string_lossy().into_owned(),
        );
        push_deny_rule(
            &mut child.default_permissions.file_write,
            runtime_dir.to_string_lossy().into_owned(),
        );
    }

    for pat in &security.enforced_file_read_deny {
        push_deny_rule(
            &mut child.default_permissions.file_read,
            expand_tilde_str(pat),
        );
    }
    for pat in &security.enforced_file_write_deny {
        push_deny_rule(
            &mut child.default_permissions.file_write,
            expand_tilde_str(pat),
        );
    }
    for pat in &security.enforced_command_work_dir_deny {
        push_deny_rule(
            &mut child.default_permissions.command_work_dir,
            expand_tilde_str(pat),
        );
    }
    for pat in &security.enforced_http_hosts_deny {
        push_deny_rule(&mut child.default_permissions.http_hosts, pat.clone());
    }
    if security.enforce_deny_on_ask == Some(true) {
        child.default_permissions.deny_on_ask = Some(true);
    }

    // Ensure profile's own temp_root_dir is in allowed_workspace_dirs if not under /tmp
    let child_tmp_norm = normalize_and_resolve_workspace_path(&child.temp_root_dir);
    if !is_system_tmp_like(&child_tmp_norm)
        && !child
            .allowed_workspace_dirs
            .iter()
            .any(|d| normalize_and_resolve_workspace_path(d) == child_tmp_norm)
    {
        child.allowed_workspace_dirs.push(child_tmp_norm);
    }

    let env_map = build_sanitized_child_env(main_cfg, profile_name, profile_dir, &child);

    Ok(PreparedParallelProfile {
        profile: profile_name.to_string(),
        profile_dir: profile_dir.to_path_buf(),
        runtime_dir,
        effective_config_path,
        log_path,
        effective_config: child,
        env_map,
    })
}

fn build_sanitized_child_env(
    main_cfg: &DaemonConfig,
    profile_name: &str,
    profile_dir: &Path,
    child_cfg: &DaemonConfig,
) -> BTreeMap<String, String> {
    let mut env_map = BTreeMap::new();

    for key in BASELINE_SAFE_ENV_KEYS {
        if let Ok(val) = std::env::var(key) {
            if !val.is_empty() {
                env_map.insert((*key).to_string(), val);
            }
        }
    }

    if let Ok(worker_bin) = std::env::var("RAGENTS_WORKER_BIN") {
        let trimmed = worker_bin.trim();
        if !trimmed.is_empty() {
            env_map.insert("RAGENTS_WORKER_BIN".to_string(), trimmed.to_string());
        }
    }

    if main_cfg.parallel.preserve_toolchain_env {
        for key in TOOLCHAIN_ENV_KEYS {
            if let Ok(val) = std::env::var(key) {
                if !val.is_empty() {
                    env_map.insert((*key).to_string(), val);
                }
            }
        }
        if let Some(host_home) = host_home_dir() {
            let cargo = host_home.join(".cargo");
            if !env_map.contains_key("CARGO_HOME") && cargo.is_dir() {
                env_map.insert(
                    "CARGO_HOME".to_string(),
                    cargo.to_string_lossy().into_owned(),
                );
            }
            let rustup = host_home.join(".rustup");
            if !env_map.contains_key("RUSTUP_HOME") && rustup.is_dir() {
                env_map.insert(
                    "RUSTUP_HOME".to_string(),
                    rustup.to_string_lossy().into_owned(),
                );
            }
        }
    }

    for key in &main_cfg.parallel.inherit_env {
        let trimmed = key.trim();
        if trimmed.is_empty() || trimmed.starts_with("RAGENTS_") {
            continue;
        }
        if let Ok(val) = std::env::var(trimmed) {
            env_map.insert(trimmed.to_string(), val);
        }
    }

    if main_cfg.parallel.isolate_home {
        let home_dir = profile_dir.join("home");
        let xdg_root = profile_dir.join("xdg");
        env_map.insert("HOME".to_string(), home_dir.to_string_lossy().into_owned());
        env_map.insert(
            "XDG_CONFIG_HOME".to_string(),
            xdg_root.join("config").to_string_lossy().into_owned(),
        );
        env_map.insert(
            "XDG_CACHE_HOME".to_string(),
            xdg_root.join("cache").to_string_lossy().into_owned(),
        );
        env_map.insert(
            "XDG_DATA_HOME".to_string(),
            xdg_root.join("data").to_string_lossy().into_owned(),
        );
        env_map.insert(
            "XDG_STATE_HOME".to_string(),
            xdg_root.join("state").to_string_lossy().into_owned(),
        );
    } else if let Some(host_home) = host_home_dir() {
        env_map.insert("HOME".to_string(), host_home.to_string_lossy().into_owned());
        for xdg in [
            "XDG_CONFIG_HOME",
            "XDG_CACHE_HOME",
            "XDG_DATA_HOME",
            "XDG_STATE_HOME",
        ] {
            if let Ok(val) = std::env::var(xdg) {
                env_map.insert(xdg.to_string(), val);
            }
        }
    }

    env_map.insert(
        "TMPDIR".to_string(),
        child_cfg.temp_root_dir.to_string_lossy().into_owned(),
    );

    for (k, v) in &main_cfg.parallel.env {
        env_map.insert(k.clone(), v.clone());
    }

    env_map.insert(
        "RAGENTS_EXTENSIONS_DIR".to_string(),
        child_cfg.extensions_dir.to_string_lossy().into_owned(),
    );
    env_map.insert(
        "RAGENTS_DAEMON_MANAGED_PROFILE".to_string(),
        profile_name.to_string(),
    );

    env_map
}

struct ManagedChildEntry {
    profile: String,
    profile_dir: PathBuf,
    config_path: PathBuf,
    effective_config_path: PathBuf,
    log_path: PathBuf,
    node_id: NodeId,
    taints: Vec<Taint>,
    state: ParallelRunState,
    pid: Option<u32>,
    started_at: Option<DateTime<Utc>>,
    exited_at: Option<DateTime<Utc>>,
    last_exit_code: Option<i32>,
    last_error: Option<String>,
    child: Option<tokio::process::Child>,
}

impl ManagedChildEntry {
    fn to_status(&self) -> ParallelProfileStatus {
        ParallelProfileStatus {
            profile: self.profile.clone(),
            profile_dir: self.profile_dir.clone(),
            config_path: self.config_path.clone(),
            node_id: Some(self.node_id.clone()),
            taints: self.taints.clone(),
            state: self.state,
            pid: self.pid,
            started_at: self.started_at,
            exited_at: self.exited_at,
            last_exit_code: self.last_exit_code,
            log_path: Some(self.log_path.clone()),
            last_error: self.last_error.clone(),
        }
    }
}

#[derive(Clone)]
pub struct ParallelSupervisor {
    main_cfg: Arc<DaemonConfig>,
    daemon_binary: PathBuf,
    control_socket: PathBuf,
    children: Arc<Mutex<HashMap<PathBuf, ManagedChildEntry>>>,
}

impl ParallelSupervisor {
    pub fn resolve_default_daemon_binary() -> Result<PathBuf, std::io::Error> {
        let exe = std::env::current_exe()?;
        let stem = exe.file_stem().and_then(|s| s.to_str()).unwrap_or("");
        if stem == "ragents" {
            return Ok(exe);
        }
        if let Some(parent) = exe.parent() {
            for candidate in [
                parent.join("ragents"),
                parent
                    .parent()
                    .map(|p| p.join("ragents"))
                    .unwrap_or_else(|| PathBuf::from("ragents")),
            ] {
                if candidate.is_file() {
                    return Ok(candidate);
                }
            }
        }
        Ok(exe)
    }

    pub async fn start(
        main_cfg: DaemonConfig,
        shutdown: CancellationToken,
    ) -> Result<Self, String> {
        let daemon_bin = Self::resolve_default_daemon_binary()
            .map_err(|e| format!("failed to resolve ragents binary: {e}"))?;
        Self::start_with_binary(main_cfg, daemon_bin, shutdown).await
    }

    pub async fn start_with_binary(
        main_cfg: DaemonConfig,
        daemon_binary: PathBuf,
        shutdown: CancellationToken,
    ) -> Result<Self, String> {
        let control_socket = main_cfg.parallel.effective_control_socket();
        let sup = Self {
            main_cfg: Arc::new(main_cfg),
            daemon_binary,
            control_socket: control_socket.clone(),
            children: Arc::new(Mutex::new(HashMap::new())),
        };

        #[cfg(unix)]
        {
            if let Some(parent) = control_socket.parent() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    format!(
                        "failed to create parallel supervisor socket directory '{}': {e}",
                        parent.display()
                    )
                })?;
            }
            let _ = std::fs::remove_file(&control_socket);
            let listener = tokio::net::UnixListener::bind(&control_socket).map_err(|e| {
                format!(
                    "failed to bind parallel supervisor control socket '{}': {e}",
                    control_socket.display()
                )
            })?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(
                    &control_socket,
                    std::fs::Permissions::from_mode(0o600),
                );
            }

            let sup_for_accept = sup.clone();
            let shutdown_for_accept = shutdown.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = shutdown_for_accept.cancelled() => break,
                        res = listener.accept() => {
                            match res {
                                Ok((stream, _)) => {
                                    let sup_req = sup_for_accept.clone();
                                    tokio::spawn(async move {
                                        handle_uds_connection(sup_req, stream).await;
                                    });
                                }
                                Err(err) => {
                                    eprintln!("[ragents-daemon] parallel supervisor accept error: {err}");
                                    break;
                                }
                            }
                        }
                    }
                }
                sup_for_accept.shutdown_all().await;
                let _ = std::fs::remove_file(&sup_for_accept.control_socket);
            });
        }

        for prof in &sup.main_cfg.parallel.autostart_profiles.clone() {
            if let Err(err) = sup.start_profile(prof).await {
                eprintln!("[ragents-daemon] failed to autostart parallel profile '{prof}': {err}");
            }
        }

        Ok(sup)
    }

    pub fn control_socket(&self) -> &Path {
        &self.control_socket
    }

    pub async fn status(&self) -> SupervisorResponse {
        let profiles = self.collect_profiles_status().await;
        SupervisorResponse {
            ok: true,
            error: None,
            main_node_id: Some(self.main_cfg.node_id.to_string()),
            control_socket: Some(self.control_socket.clone()),
            trusted_roots: self.main_cfg.parallel.effective_trusted_roots(),
            max_daemons: self.main_cfg.parallel.max_daemons,
            profiles,
        }
    }

    async fn refresh_child_exits_locked(guard: &mut HashMap<PathBuf, ManagedChildEntry>) {
        for entry in guard.values_mut() {
            if entry.state == ParallelRunState::Running {
                if let Some(ref mut child) = entry.child {
                    match child.try_wait() {
                        Ok(Some(status)) => {
                            entry.state = ParallelRunState::Exited;
                            entry.exited_at = Some(Utc::now());
                            entry.last_exit_code = status.code();
                            entry.pid = None;
                            entry.child = None;
                            let _ = std::fs::remove_file(&entry.effective_config_path);
                        }
                        Ok(None) => {}
                        Err(err) => {
                            entry.state = ParallelRunState::Exited;
                            entry.exited_at = Some(Utc::now());
                            entry.last_error = Some(err.to_string());
                            entry.pid = None;
                            entry.child = None;
                            let _ = std::fs::remove_file(&entry.effective_config_path);
                        }
                    }
                }
            }
        }
    }

    pub async fn collect_profiles_status(&self) -> Vec<ParallelProfileStatus> {
        let discovered = discover_parallel_profiles(&self.main_cfg);
        let mut guard = self.children.lock().await;
        Self::refresh_child_exits_locked(&mut guard).await;

        let mut list = Vec::new();
        let mut seen = std::collections::HashSet::new();

        for disc in discovered {
            seen.insert(disc.profile_dir.clone());
            if let Some(entry) = guard.get(&disc.profile_dir) {
                list.push(entry.to_status());
            } else {
                let parsed = DaemonConfig::load_from_file_raw(&disc.config_path).ok();
                list.push(ParallelProfileStatus {
                    profile: disc.profile,
                    profile_dir: disc.profile_dir.clone(),
                    config_path: disc.config_path,
                    node_id: parsed.as_ref().map(|c| c.node_id.clone()),
                    taints: parsed.map(|c| c.taints).unwrap_or_default(),
                    state: ParallelRunState::Stopped,
                    pid: None,
                    started_at: None,
                    exited_at: None,
                    last_exit_code: None,
                    log_path: Some(disc.profile_dir.join(".runtime/daemon.log")),
                    last_error: None,
                });
            }
        }

        for (dir, entry) in guard.iter() {
            if !seen.contains(dir) {
                list.push(entry.to_status());
            }
        }

        list.sort_by(|a, b| a.profile.cmp(&b.profile));
        list
    }

    pub async fn start_profile(&self, profile_arg: &str) -> Result<ParallelProfileStatus, String> {
        let (profile_name, profile_dir) = resolve_trusted_profile_dir(&self.main_cfg, profile_arg)?;

        let active_siblings = {
            let mut guard = self.children.lock().await;
            Self::refresh_child_exits_locked(&mut guard).await;

            if let Some(existing) = guard.get(&profile_dir) {
                if existing.state == ParallelRunState::Running {
                    return Err(format!(
                        "parallel profile '{}' is already running (pid={:?})",
                        profile_name, existing.pid
                    ));
                }
            }

            let running_count = guard
                .values()
                .filter(|e| e.state == ParallelRunState::Running)
                .count();
            if running_count >= self.main_cfg.parallel.max_daemons {
                return Err(format!(
                    "max parallel daemons limit reached ({running_count}/{})",
                    self.main_cfg.parallel.max_daemons
                ));
            }

            guard
                .values()
                .filter(|e| e.state == ParallelRunState::Running)
                .map(|e| e.node_id.clone())
                .collect::<Vec<_>>()
        };

        let prepared = prepare_effective_profile_config(
            &self.main_cfg,
            &profile_name,
            &profile_dir,
            &active_siblings,
        )?;

        std::fs::create_dir_all(&prepared.runtime_dir).map_err(|e| {
            format!(
                "failed to create runtime dir '{}': {e}",
                prepared.runtime_dir.display()
            )
        })?;
        std::fs::create_dir_all(&prepared.effective_config.temp_root_dir).map_err(|e| {
            format!(
                "failed to create temp_root_dir '{}': {e}",
                prepared.effective_config.temp_root_dir.display()
            )
        })?;
        std::fs::create_dir_all(&prepared.effective_config.extensions_dir).map_err(|e| {
            format!(
                "failed to create extensions_dir '{}': {e}",
                prepared.effective_config.extensions_dir.display()
            )
        })?;
        if self.main_cfg.parallel.isolate_home {
            let home_dir = profile_dir.join("home");
            std::fs::create_dir_all(&home_dir).map_err(|e| {
                format!(
                    "failed to create profile home '{}': {e}",
                    home_dir.display()
                )
            })?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(&home_dir, std::fs::Permissions::from_mode(0o700));
                let _ = std::fs::set_permissions(
                    &prepared.runtime_dir,
                    std::fs::Permissions::from_mode(0o700),
                );
            }
        }

        let effective_toml = toml::to_string_pretty(&prepared.effective_config)
            .map_err(|e| format!("failed to serialize effective daemon config: {e}"))?;
        std::fs::write(&prepared.effective_config_path, &effective_toml).map_err(|e| {
            format!(
                "failed to write {}: {e}",
                prepared.effective_config_path.display()
            )
        })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(
                &prepared.effective_config_path,
                std::fs::Permissions::from_mode(0o600),
            );
        }

        let stdout_file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&prepared.log_path)
            .map_err(|e| format!("failed to open {}: {e}", prepared.log_path.display()))?;
        let stderr_file = stdout_file
            .try_clone()
            .map_err(|e| format!("failed to clone log handle: {e}"))?;

        let mut cmd = tokio::process::Command::new(&self.daemon_binary);
        cmd.arg("daemon")
            .arg("--config")
            .arg(&prepared.effective_config_path)
            .current_dir(&prepared.profile_dir)
            .env_clear()
            .envs(&prepared.env_map)
            .stdin(Stdio::null())
            .stdout(Stdio::from(stdout_file))
            .stderr(Stdio::from(stderr_file));

        #[cfg(unix)]
        {
            cmd.process_group(0);
        }

        let child = cmd.spawn().map_err(|e| {
            let _ = std::fs::remove_file(&prepared.effective_config_path);
            format!(
                "failed to spawn daemon binary '{}': {e}",
                self.daemon_binary.display()
            )
        })?;
        let pid = child.id();

        let entry = ManagedChildEntry {
            profile: prepared.profile.clone(),
            profile_dir: prepared.profile_dir.clone(),
            config_path: prepared.profile_dir.join("daemon.toml"),
            effective_config_path: prepared.effective_config_path.clone(),
            log_path: prepared.log_path.clone(),
            node_id: prepared.effective_config.node_id.clone(),
            taints: prepared.effective_config.taints.clone(),
            state: ParallelRunState::Running,
            pid,
            started_at: Some(Utc::now()),
            exited_at: None,
            last_exit_code: None,
            last_error: None,
            child: Some(child),
        };
        let status = entry.to_status();

        {
            let mut guard = self.children.lock().await;
            guard.insert(prepared.profile_dir, entry);
        }

        Ok(status)
    }

    pub async fn stop_profile(&self, profile_arg: &str) -> Result<ParallelProfileStatus, String> {
        let target_dir =
            if let Ok((_, dir)) = resolve_trusted_profile_dir(&self.main_cfg, profile_arg) {
                dir
            } else {
                let guard = self.children.lock().await;
                guard
                    .values()
                    .find(|e| e.profile == profile_arg)
                    .map(|e| e.profile_dir.clone())
                    .ok_or_else(|| format!("parallel profile '{profile_arg}' not found"))?
            };

        let mut taken_child = {
            let mut guard = self.children.lock().await;
            Self::refresh_child_exits_locked(&mut guard).await;
            let entry = guard
                .get_mut(&target_dir)
                .ok_or_else(|| format!("parallel profile '{profile_arg}' is not running"))?;
            if entry.state != ParallelRunState::Running {
                return Ok(entry.to_status());
            }
            (
                entry.pid,
                entry.child.take(),
                entry.effective_config_path.clone(),
            )
        };

        let exit_code = stop_child_gracefully(taken_child.0, taken_child.1.take()).await;
        let _ = std::fs::remove_file(&taken_child.2);

        let mut guard = self.children.lock().await;
        let entry = guard
            .get_mut(&target_dir)
            .ok_or_else(|| format!("parallel profile '{profile_arg}' disappeared"))?;
        entry.state = ParallelRunState::Exited;
        entry.pid = None;
        entry.exited_at = Some(Utc::now());
        entry.last_exit_code = exit_code;
        Ok(entry.to_status())
    }

    pub async fn shutdown_all(&self) {
        let mut to_stop = Vec::new();
        {
            let mut guard = self.children.lock().await;
            Self::refresh_child_exits_locked(&mut guard).await;
            for (dir, entry) in guard.iter_mut() {
                if entry.state == ParallelRunState::Running {
                    to_stop.push((
                        dir.clone(),
                        entry.pid,
                        entry.child.take(),
                        entry.effective_config_path.clone(),
                    ));
                }
            }
        }
        for (dir, pid, child_opt, eff_cfg_path) in to_stop {
            let exit_code = stop_child_gracefully(pid, child_opt).await;
            let _ = std::fs::remove_file(&eff_cfg_path);
            let mut guard = self.children.lock().await;
            if let Some(entry) = guard.get_mut(&dir) {
                entry.state = ParallelRunState::Exited;
                entry.pid = None;
                entry.exited_at = Some(Utc::now());
                entry.last_exit_code = exit_code;
            }
        }
    }
}

async fn stop_child_gracefully(
    pid_opt: Option<u32>,
    child_opt: Option<tokio::process::Child>,
) -> Option<i32> {
    let mut child = child_opt?;

    #[cfg(unix)]
    if let Some(pid) = pid_opt.or_else(|| child.id()) {
        if pid > 1 {
            extern "C" {
                fn kill(pid: i32, sig: i32) -> i32;
            }
            unsafe {
                let _ = kill(pid as i32, 15);
            }
        }
    }
    #[cfg(not(unix))]
    let _ = pid_opt;

    match tokio::time::timeout(Duration::from_secs(5), child.wait()).await {
        Ok(Ok(status)) => return status.code(),
        Ok(Err(_)) => return None,
        Err(_) => {}
    }

    #[cfg(unix)]
    if let Some(pid) = pid_opt.or_else(|| child.id()) {
        if pid > 1 {
            extern "C" {
                fn kill(pid: i32, sig: i32) -> i32;
            }
            unsafe {
                let _ = kill(-(pid as i32), 9);
            }
        }
    }
    let _ = child.kill().await;
    child.wait().await.ok().and_then(|s| s.code())
}

#[cfg(unix)]
async fn handle_uds_connection(sup: ParallelSupervisor, stream: tokio::net::UnixStream) {
    let (reader, mut writer) = tokio::io::split(stream);
    let mut lines = BufReader::new(reader).lines();
    let Ok(Some(line)) = lines.next_line().await else {
        return;
    };

    let resp = match serde_json::from_str::<SupervisorRequest>(&line) {
        Ok(SupervisorRequest::Status) | Ok(SupervisorRequest::List) => sup.status().await,
        Ok(SupervisorRequest::Start { profile }) => match sup.start_profile(&profile).await {
            Ok(st) => SupervisorResponse {
                ok: true,
                error: None,
                main_node_id: Some(sup.main_cfg.node_id.to_string()),
                control_socket: Some(sup.control_socket.clone()),
                trusted_roots: sup.main_cfg.parallel.effective_trusted_roots(),
                max_daemons: sup.main_cfg.parallel.max_daemons,
                profiles: vec![st],
            },
            Err(err) => SupervisorResponse {
                ok: false,
                error: Some(err),
                main_node_id: Some(sup.main_cfg.node_id.to_string()),
                control_socket: Some(sup.control_socket.clone()),
                trusted_roots: sup.main_cfg.parallel.effective_trusted_roots(),
                max_daemons: sup.main_cfg.parallel.max_daemons,
                profiles: Vec::new(),
            },
        },
        Ok(SupervisorRequest::Stop { profile }) => match sup.stop_profile(&profile).await {
            Ok(st) => SupervisorResponse {
                ok: true,
                error: None,
                main_node_id: Some(sup.main_cfg.node_id.to_string()),
                control_socket: Some(sup.control_socket.clone()),
                trusted_roots: sup.main_cfg.parallel.effective_trusted_roots(),
                max_daemons: sup.main_cfg.parallel.max_daemons,
                profiles: vec![st],
            },
            Err(err) => SupervisorResponse {
                ok: false,
                error: Some(err),
                main_node_id: Some(sup.main_cfg.node_id.to_string()),
                control_socket: Some(sup.control_socket.clone()),
                trusted_roots: sup.main_cfg.parallel.effective_trusted_roots(),
                max_daemons: sup.main_cfg.parallel.max_daemons,
                profiles: Vec::new(),
            },
        },
        Err(err) => SupervisorResponse {
            ok: false,
            error: Some(format!("invalid supervisor request JSON: {err}")),
            main_node_id: None,
            control_socket: Some(sup.control_socket.clone()),
            trusted_roots: Vec::new(),
            max_daemons: 0,
            profiles: Vec::new(),
        },
    };

    if let Ok(json_line) = serde_json::to_string(&resp) {
        let _ = writer.write_all(json_line.as_bytes()).await;
        let _ = writer.write_all(b"\n").await;
        let _ = writer.flush().await;
    }
}

#[cfg(unix)]
pub async fn send_supervisor_request(
    socket_path: &Path,
    req: &SupervisorRequest,
) -> Result<SupervisorResponse, String> {
    let stream = tokio::net::UnixStream::connect(socket_path)
        .await
        .map_err(|e| {
            format!(
                "failed to connect to main-daemon parallel supervisor socket '{}' (is the main `ragents daemon` running with `[parallel] enabled = true`?): {e}",
                socket_path.display()
            )
        })?;
    let (reader, mut writer) = tokio::io::split(stream);
    let mut payload =
        serde_json::to_string(req).map_err(|e| format!("serialize supervisor request: {e}"))?;
    payload.push('\n');
    writer
        .write_all(payload.as_bytes())
        .await
        .map_err(|e| format!("write supervisor request: {e}"))?;
    writer
        .flush()
        .await
        .map_err(|e| format!("flush supervisor request: {e}"))?;

    let mut lines = BufReader::new(reader).lines();
    let resp_line = lines
        .next_line()
        .await
        .map_err(|e| format!("read supervisor response: {e}"))?
        .ok_or_else(|| "supervisor closed connection without response".to_string())?;
    serde_json::from_str::<SupervisorResponse>(&resp_line)
        .map_err(|e| format!("parse supervisor response: {e}"))
}

#[cfg(not(unix))]
pub async fn send_supervisor_request(
    _socket_path: &Path,
    _req: &SupervisorRequest,
) -> Result<SupervisorResponse, String> {
    Err("parallel supervisor Unix socket is only supported on Unix platforms".to_string())
}
