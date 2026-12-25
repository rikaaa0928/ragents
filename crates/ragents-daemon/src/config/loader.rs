use super::{
    default_allowed_workspace_dirs, default_auto_discover_models, default_config_dir,
    default_max_cached_extension_versions, default_max_concurrent_runners,
    default_max_tool_calls_per_turn, default_system_prompt, default_temp_root,
    ensure_default_tmp_in_allowed_dirs, expand_tilde, parse_workspace_dirs_csv, DaemonConfig,
    DaemonConfigError, ExecutorMode, LocalModelConfig, ParallelDaemonConfig,
};
use ragents_protocol::*;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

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
            extensions_dir: default_config_dir().join("extensions"),
            max_cached_extension_versions: default_max_cached_extension_versions(),
            allowed_workspace_dirs,
            labels: BTreeMap::new(),
            taints: Vec::new(),
            auto_discover_models: default_auto_discover_models(),
            use_cluster_models: true,
            models: BTreeMap::new(),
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
            extensions_dir: default_config_dir().join("extensions"),
            max_cached_extension_versions: default_max_cached_extension_versions(),
            allowed_workspace_dirs,
            labels: BTreeMap::new(),
            taints: Vec::new(),
            auto_discover_models: default_auto_discover_models(),
            use_cluster_models: true,
            models,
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

    pub fn to_node_spec(&self, discovered: &BTreeMap<String, LocalModelConfig>) -> NodeSpec {
        NodeSpec {
            executor_mode: self.executor_mode,
            temp_root_dir: self.temp_root_dir.clone(),
            extensions_dir: self.extensions_dir.clone(),
            parallel_enabled: self.parallel.enabled,
            labels: self.labels.clone(),
            node_prompt: Some(self.default_system_prompt.clone()),
            base_permissions: self.default_permissions.clone(),
            base_taints: self.taints.clone(),
            local_models: self.supported_models_with_discovered(discovered),
            local_default_model: self.default_model.clone(),
            use_cluster_models: self.use_cluster_models,
            max_concurrent_runners: self.max_concurrent_runners.max(1),
            max_turns: self.max_turns,
            max_tool_calls_per_turn: self.max_tool_calls_per_turn,
            allowed_workspace_dirs: self.effective_allowed_workspace_dir_strings(),
            max_cached_extension_versions: self.max_cached_extension_versions,
        }
    }

    pub fn is_supervised_parallel_child(&self) -> bool {
        !self.parallel.enabled && !self.parallel.trusted_roots.is_empty()
    }

    pub fn effective_allowed_workspace_dirs_for_node(&self, node: &Node) -> Vec<PathBuf> {
        let mut dirs: Vec<PathBuf> = if node.status.allowed_workspace_dirs.is_empty() {
            self.allowed_workspace_dirs.clone()
        } else {
            node.status
                .allowed_workspace_dirs
                .iter()
                .map(PathBuf::from)
                .collect()
        };
        if self.is_supervised_parallel_child() {
            let sec = &self.parallel.security;
            let profile_norm =
                normalize_and_resolve_workspace_path(&self.parallel.trusted_roots[0]);
            let roots: Vec<PathBuf> = sec
                .allowed_workspace_roots
                .iter()
                .map(|r| normalize_and_resolve_workspace_path(&expand_tilde(r)))
                .collect();
            let main_cfg_norm = normalize_and_resolve_workspace_path(&super::default_config_dir());
            let tmp_norm = normalize_and_resolve_workspace_path(Path::new("/tmp"));
            let sys_tmp_norm = normalize_and_resolve_workspace_path(&std::env::temp_dir());
            dirs.retain(|d| {
                let norm = normalize_and_resolve_workspace_path(d);
                if norm == tmp_norm || norm == sys_tmp_norm {
                    return true;
                }
                if sec.protect_main_config_dir && norm.starts_with(&main_cfg_norm) {
                    return false;
                }
                if !roots.is_empty() {
                    return norm.starts_with(&profile_norm)
                        || roots.iter().any(|r| norm.starts_with(r));
                }
                true
            });
        }
        ensure_default_tmp_in_allowed_dirs(&mut dirs);
        dirs
    }

    pub fn validate_workspace_path_for_node(
        &self,
        node: &Node,
        workspace_path: &Path,
    ) -> Result<(), DaemonConfigError> {
        let allowed = self.effective_allowed_workspace_dirs_for_node(node);
        if is_workspace_path_allowed(workspace_path, &allowed) {
            Ok(())
        } else {
            Err(DaemonConfigError::DisallowedWorkspacePath {
                node_id: self.node_id.to_string(),
                workspace_path: workspace_path.display().to_string(),
                allowed: allowed
                    .into_iter()
                    .map(|p| p.to_string_lossy().to_string())
                    .collect(),
            })
        }
    }

    pub fn enforce_security_ceiling_on_permissions(&self, policy: &mut PermissionPolicyLayer) {
        fn append_denies(dst: &mut Option<RuleSet<String>>, src: &Option<RuleSet<String>>) {
            let Some(denies) = src.as_ref().and_then(|r| r.deny.as_ref()) else {
                return;
            };
            let rs = dst.get_or_insert_with(RuleSet::default);
            let out = rs.deny.get_or_insert_with(Vec::new);
            for d in denies {
                if !out.contains(d) {
                    out.push(d.clone());
                }
            }
        }
        append_denies(&mut policy.file_read, &self.default_permissions.file_read);
        append_denies(&mut policy.file_write, &self.default_permissions.file_write);
        append_denies(
            &mut policy.command_work_dir,
            &self.default_permissions.command_work_dir,
        );
        append_denies(&mut policy.http_hosts, &self.default_permissions.http_hosts);
        if self.default_permissions.deny_on_ask == Some(true)
            || (self.is_supervised_parallel_child()
                && self.parallel.security.enforce_deny_on_ask == Some(true))
        {
            policy.deny_on_ask = Some(true);
        }
    }
}
