use super::{
    DiscoveredProfile, PreparedParallelProfile, BASELINE_SAFE_ENV_KEYS, TOOLCHAIN_ENV_KEYS,
};
use crate::config::{
    default_config_dir, expand_tilde, expand_tilde_str, host_home_dir, DaemonConfig,
};
use ragents_protocol::{
    normalize_and_resolve_workspace_path, NodeId, PermissionPolicyLayer, RuleSet, TaintEffect,
};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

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

    // Preserve local ParallelSecurityCeiling on child DaemonConfig so remote PATCH overrides
    // cannot bypass allowed_workspace_roots / deny_on_ask / enforced_deny rules at runtime.
    child.parallel.enabled = false;
    child.parallel.trusted_roots = vec![profile_dir.to_path_buf()];
    child.parallel.security = security.clone();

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
