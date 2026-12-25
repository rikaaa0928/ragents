use ragents_protocol::{ClusterModelSpec, ClusterProviderSpec};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use thiserror::Error;

#[derive(Debug, Clone)]
pub struct DiscoveredModelMeta {
    pub id: String,
    pub capabilities: Vec<String>,
    pub owned_by: Option<String>,
    pub provider: ApiserverProviderConfig,
}

pub fn extract_models_from_v1_models_json(
    val: &serde_json::Value,
    provider: &ApiserverProviderConfig,
) -> Vec<DiscoveredModelMeta> {
    let mut out = Vec::new();
    let arr_opt = val
        .get("data")
        .and_then(|v| v.as_array())
        .or_else(|| val.get("models").and_then(|v| v.as_array()))
        .or_else(|| val.as_array());

    let Some(arr) = arr_opt else {
        return out;
    };

    for item in arr {
        let maybe_id = item
            .get("id")
            .and_then(|v| v.as_str())
            .or_else(|| item.get("name").and_then(|v| v.as_str()))
            .or_else(|| item.as_str());
        let Some(raw_id) = maybe_id else {
            continue;
        };
        let id = raw_id.trim();
        if id.is_empty() || out.iter().any(|x: &DiscoveredModelMeta| x.id == id) {
            continue;
        }
        let capabilities = item
            .get("capabilities")
            .and_then(|v| v.as_array())
            .map(|caps| {
                caps.iter()
                    .filter_map(|c| c.as_str().map(|s| s.trim().to_string()))
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default();
        let owned_by = item
            .get("owned_by")
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        out.push(DiscoveredModelMeta {
            id: id.to_string(),
            capabilities,
            owned_by,
            provider: provider.clone(),
        });
    }
    out
}

pub(crate) fn install_req_from_config(
    cfg: ApiserverInstallExtensionConfig,
) -> ragents_protocol::InstallClusterExtensionRequest {
    let exact_ver = cfg
        .version
        .as_deref()
        .and_then(|s| ragents_protocol::SemVer::parse(s).ok());
    ragents_protocol::InstallClusterExtensionRequest {
        id: cfg.id,
        version_req: cfg.version,
        wasm_url: cfg.wasm_url,
        mirrors: cfg.mirrors,
        sha256: cfg.sha256,
        version: exact_ver,
        wit_version: cfg.wit_version,
        enabled: cfg.enabled,
        config: cfg.config,
        allowed_dirs: cfg.allowed_dirs,
        filter_env: cfg.filter_env,
    }
}

pub(crate) fn interceptor_req_from_config(
    cfg: ApiserverInstallInterceptorConfig,
) -> ragents_protocol::UpsertClusterInterceptorRequest {
    let exact_ver = cfg
        .version
        .as_deref()
        .and_then(|s| ragents_protocol::SemVer::parse(s).ok());
    ragents_protocol::UpsertClusterInterceptorRequest {
        id: cfg.id,
        extension_id: cfg.extension_id,
        version_req: cfg.version,
        wasm_url: cfg.wasm_url,
        mirrors: cfg.mirrors,
        sha256: cfg.sha256,
        version: exact_ver,
        allowed_dirs: cfg.allowed_dirs,
        webhook_endpoint: cfg.webhook_endpoint,
        hooks: cfg.hooks,
        priority: cfg.priority,
        timeout_ms: cfg.timeout_ms,
        fail_policy: cfg.fail_policy,
        enabled: cfg.enabled,
        config: cfg.config,
    }
}

pub(crate) fn canonicalize_json(val: &serde_json::Value) -> String {
    match val {
        serde_json::Value::Object(map) => {
            let mut entries: Vec<(&String, &serde_json::Value)> = map.iter().collect();
            entries.sort_by(|a, b| a.0.cmp(b.0));
            let parts: Vec<String> = entries
                .into_iter()
                .map(|(k, v)| {
                    format!(
                        "{}:{}",
                        serde_json::to_string(k).unwrap_or_default(),
                        canonicalize_json(v)
                    )
                })
                .collect();
            format!("{{{}}}", parts.join(","))
        }
        serde_json::Value::Array(arr) => {
            let parts: Vec<String> = arr.iter().map(canonicalize_json).collect();
            format!("[{}]", parts.join(","))
        }
        other => serde_json::to_string(other).unwrap_or_default(),
    }
}

pub fn validate_sha256_hex(
    raw: &str,
) -> Result<(), crate::extension_catalog::ExtensionCatalogError> {
    let trimmed = raw.trim();
    if trimmed.len() != 64 || !trimmed.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(crate::extension_catalog::ExtensionCatalogError::BadRequest(
            format!("invalid sha256 digest '{raw}' (expected 64 hex chars)"),
        ));
    }
    Ok(())
}

pub fn resolve_relative_source(
    base_source: &str,
    rel_or_abs: &str,
) -> Result<String, crate::extension_catalog::ExtensionCatalogError> {
    let trimmed = rel_or_abs.trim();
    if trimmed.starts_with("http://")
        || trimmed.starts_with("https://")
        || trimmed.starts_with("file://")
    {
        return Ok(trimmed.to_string());
    }
    if base_source.starts_with("http://") || base_source.starts_with("https://") {
        let base_url = url::Url::parse(base_source).map_err(|e| {
            crate::extension_catalog::ExtensionCatalogError::BadRequest(format!(
                "invalid base URL '{base_source}': {e}"
            ))
        })?;
        let joined = base_url.join(trimmed).map_err(|e| {
            crate::extension_catalog::ExtensionCatalogError::BadRequest(format!(
                "failed to resolve '{trimmed}' against '{base_source}': {e}"
            ))
        })?;
        return Ok(joined.to_string());
    }
    let base_path = if let Some(rest) = base_source.strip_prefix("file://") {
        Path::new(rest)
    } else {
        Path::new(base_source)
    };
    let parent = base_path.parent().unwrap_or_else(|| Path::new("."));
    Ok(parent.join(trimmed).to_string_lossy().into_owned())
}

#[derive(Debug, Error)]
pub enum ApiserverConfigError {
    #[error("failed to read apiserver config: {0}")]
    Io(#[from] std::io::Error),
    #[error("failed to parse apiserver config toml: {0}")]
    Toml(#[from] toml::de::Error),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ApiserverProviderConfig {
    #[serde(default)]
    pub name: Option<String>,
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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ApiserverModelConfig {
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

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ApiserverInstallExtensionConfig {
    pub id: ragents_protocol::CanonicalExtensionId,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub wasm_url: Option<String>,
    #[serde(default)]
    pub mirrors: Vec<String>,
    #[serde(default)]
    pub sha256: Option<String>,
    #[serde(default)]
    pub wit_version: Option<String>,
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub config: Option<serde_json::Value>,
    #[serde(default)]
    pub allowed_dirs: Option<Vec<String>>,
    #[serde(default)]
    pub filter_env: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ApiserverInstallInterceptorConfig {
    pub id: String,
    #[serde(default)]
    pub extension_id: Option<ragents_protocol::CanonicalExtensionId>,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub wasm_url: Option<String>,
    #[serde(default)]
    pub mirrors: Vec<String>,
    #[serde(default)]
    pub sha256: Option<String>,
    #[serde(default)]
    pub allowed_dirs: Vec<PathBuf>,
    #[serde(default)]
    pub webhook_endpoint: Option<String>,
    #[serde(default)]
    pub hooks: Vec<ragents_protocol::DaemonHookKind>,
    #[serde(default)]
    pub priority: Option<i32>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    #[serde(default)]
    pub fail_policy: Option<ragents_protocol::ExtensionFailPolicy>,
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub config: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct ApiserverExtensionsConfig {
    #[serde(default)]
    pub repo_collections: Vec<String>,
    #[serde(default)]
    pub repositories: Vec<ragents_protocol::ExtensionRepoEntry>,
    #[serde(default)]
    pub install: Vec<ApiserverInstallExtensionConfig>,
    #[serde(default)]
    pub interceptors: Vec<ApiserverInstallInterceptorConfig>,
}

impl ApiserverExtensionsConfig {
    pub fn is_empty(&self) -> bool {
        self.repo_collections.is_empty()
            && self.repositories.is_empty()
            && self.install.is_empty()
            && self.interceptors.is_empty()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiserverConfig {
    #[serde(default)]
    pub system_prompt: Option<String>,
    #[serde(default = "default_true")]
    pub auto_discover_models: bool,
    #[serde(default)]
    pub default_model: Option<String>,
    #[serde(default)]
    pub providers: Vec<ApiserverProviderConfig>,
    #[serde(default)]
    pub models: BTreeMap<String, ApiserverModelConfig>,
    #[serde(default)]
    pub extensions: ApiserverExtensionsConfig,
}

impl Default for ApiserverConfig {
    fn default() -> Self {
        Self {
            system_prompt: None,
            auto_discover_models: true,
            default_model: None,
            providers: Vec::new(),
            models: BTreeMap::new(),
            extensions: ApiserverExtensionsConfig::default(),
        }
    }
}

pub(crate) fn resolve_key(api_key: Option<&str>, api_key_env: Option<&str>) -> String {
    if let Some(inline) = api_key {
        let trimmed = inline.trim();
        if !trimmed.is_empty() && !trimmed.starts_with("${") {
            return trimmed.to_string();
        }
    }
    if let Some(env_name) = api_key_env {
        if let Ok(val) = std::env::var(env_name.trim()) {
            if !val.trim().is_empty() {
                return val;
            }
        }
    }
    if let Ok(val) = std::env::var("RAGENTS_API_KEY") {
        if !val.trim().is_empty() {
            return val;
        }
    }
    String::new()
}

pub(crate) fn apply_env_overrides(cfg: &mut ApiserverConfig) {
    if cfg.system_prompt.is_none() {
        if let Ok(env_prompt) = std::env::var("RAGENTS_SYSTEM_PROMPT") {
            let trimmed = env_prompt.trim();
            if !trimmed.is_empty() {
                cfg.system_prompt = Some(trimmed.to_string());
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

    let env_base_urls: Vec<String> = std::env::var("RAGENTS_BASE_URL")
        .ok()
        .map(|s| {
            s.split(',')
                .map(|part| part.trim().trim_end_matches('/').to_string())
                .filter(|part| !part.is_empty())
                .collect()
        })
        .unwrap_or_default();

    let first_env_base = env_base_urls.first().cloned();
    if let Some(ref primary_base) = first_env_base {
        for p in &mut cfg.providers {
            if p.base_url.trim().is_empty() || p.base_url.trim() == "${RAGENTS_BASE_URL}" {
                p.base_url = primary_base.clone();
            }
        }
        for m in cfg.models.values_mut() {
            if m.base_url.trim().is_empty() || m.base_url.trim() == "${RAGENTS_BASE_URL}" {
                m.base_url = primary_base.clone();
            }
        }
        for url in &env_base_urls {
            let already = cfg
                .providers
                .iter()
                .any(|p| p.base_url.trim().trim_end_matches('/') == url);
            if !already {
                cfg.providers.push(ApiserverProviderConfig {
                    name: Some("env".to_string()),
                    base_url: url.clone(),
                    api_key: None,
                    api_key_env: Some("RAGENTS_API_KEY".to_string()),
                    extra_headers: BTreeMap::new(),
                    default_temperature: None,
                    default_max_output_tokens: None,
                });
            }
        }
    }

    if let Ok(env_model) = std::env::var("RAGENTS_MODEL") {
        let trimmed = env_model.trim();
        if !trimmed.is_empty() {
            if cfg.default_model.is_none() {
                cfg.default_model = Some(trimmed.to_string());
            }
            if let Some(ref primary_base) = first_env_base {
                cfg.models
                    .entry(trimmed.to_string())
                    .or_insert_with(|| ApiserverModelConfig {
                        base_url: primary_base.clone(),
                        api_key: None,
                        api_key_env: Some("RAGENTS_API_KEY".to_string()),
                        extra_headers: BTreeMap::new(),
                        default_temperature: None,
                        default_max_output_tokens: None,
                    });
            }
        }
    }

    cfg.providers.retain(|p| {
        let t = p.base_url.trim();
        !t.is_empty() && !t.starts_with("${")
    });
    cfg.models.retain(|_, m| {
        let t = m.base_url.trim();
        !t.is_empty() && !t.starts_with("${")
    });
}

fn default_apiserver_config_dir() -> PathBuf {
    if let Ok(dir) = std::env::var("RAGENTS_CONFIG_DIR") {
        let trimmed = dir.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed);
        }
    }
    if let Ok(xdg) = std::env::var("XDG_CONFIG_HOME") {
        let trimmed = xdg.trim();
        if !trimmed.is_empty() {
            return Path::new(trimmed).join("ragents");
        }
    }
    if let Ok(home) = std::env::var("HOME").or_else(|_| std::env::var("USERPROFILE")) {
        let trimmed = home.trim();
        if !trimmed.is_empty() {
            return Path::new(trimmed).join(".config/ragents");
        }
    }
    PathBuf::from("/etc/ragents")
}

impl ApiserverConfig {
    pub fn load_from_env() -> Self {
        if let Ok(cfg_path) = std::env::var("RAGENTS_APISERVER_CONFIG") {
            let trimmed = cfg_path.trim();
            if !trimmed.is_empty() {
                if let Ok(loaded) = Self::load_from_file(trimmed) {
                    return loaded;
                }
            }
        }
        for candidate in [
            default_apiserver_config_dir().join("apiserver.toml"),
            PathBuf::from("/etc/ragents/apiserver.toml"),
        ] {
            if candidate.is_file() {
                if let Ok(loaded) = Self::load_from_file(&candidate) {
                    return loaded;
                }
            }
        }
        let mut cfg = Self::default();
        apply_env_overrides(&mut cfg);
        cfg
    }

    pub fn load_from_file(path: impl AsRef<Path>) -> Result<Self, ApiserverConfigError> {
        let content = std::fs::read_to_string(path)?;
        let mut cfg: Self = toml::from_str(&content)?;
        apply_env_overrides(&mut cfg);
        Ok(cfg)
    }

    pub fn to_sanitized_parts(
        &self,
    ) -> (
        String,
        bool,
        Option<String>,
        Vec<ClusterProviderSpec>,
        BTreeMap<String, ClusterModelSpec>,
        bool,
    ) {
        let system_prompt = self
            .system_prompt
            .clone()
            .or_else(|| {
                std::env::var("RAGENTS_SYSTEM_PROMPT")
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
            })
            .unwrap_or_default();
        let providers = self
            .providers
            .iter()
            .map(|p| ClusterProviderSpec {
                name: p.name.clone(),
                base_url: p.base_url.clone(),
                has_api_key: !resolve_key(p.api_key.as_deref(), p.api_key_env.as_deref())
                    .is_empty(),
                default_temperature: p.default_temperature,
                default_max_output_tokens: p.default_max_output_tokens,
            })
            .collect();
        let models = self
            .models
            .iter()
            .map(|(k, m)| {
                (
                    k.clone(),
                    ClusterModelSpec {
                        base_url: m.base_url.clone(),
                        has_api_key: !resolve_key(m.api_key.as_deref(), m.api_key_env.as_deref())
                            .is_empty(),
                        default_temperature: m.default_temperature,
                        default_max_output_tokens: m.default_max_output_tokens,
                    },
                )
            })
            .collect();
        let has_global_api_key = !resolve_key(None, None).is_empty();
        (
            system_prompt,
            self.auto_discover_models,
            self.default_model.clone(),
            providers,
            models,
            has_global_api_key,
        )
    }
}
