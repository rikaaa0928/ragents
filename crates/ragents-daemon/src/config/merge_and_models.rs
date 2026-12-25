use super::{DaemonConfig, DaemonConfigError, LocalModelConfig};
use ragents_core::ModelEndpointConfig;
use ragents_protocol::*;
use std::collections::BTreeMap;

impl DaemonConfig {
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
            Vec::new(),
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
        effective_extensions: Vec<ExtensionSpec>,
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
