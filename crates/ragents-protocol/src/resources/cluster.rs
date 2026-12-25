use super::{
    default_true, ClusterExtensionSpec, ClusterInterceptorSpec, ExtensionRepoEntry, ObjectMeta,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const CLUSTER_RESOURCE_ID: &str = "cluster";
pub const DEFAULT_CLUSTER_LEASE_TTL_MS: u64 = 30_000;

fn default_cluster_lease_ttl_ms() -> u64 {
    DEFAULT_CLUSTER_LEASE_TTL_MS
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Cluster {
    pub metadata: ObjectMeta,
    pub spec: ClusterSpec,
    #[serde(default)]
    pub mut_spec: ClusterMutSpec,
    pub status: ClusterStatus,
}

/// Sanitized provider entry exposed on `ClusterSpec` (secrets remain exclusively in `apiserver.toml`/env).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterProviderSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub base_url: String,
    #[serde(default)]
    pub has_api_key: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_temperature: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_max_output_tokens: Option<i32>,
}

/// Sanitized static model entry exposed on `ClusterSpec` (secrets remain exclusively in `apiserver.toml`/env).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterModelSpec {
    pub base_url: String,
    #[serde(default)]
    pub has_api_key: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_temperature: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_max_output_tokens: Option<i32>,
}

/// Editable non-secret model configuration entry in `ClusterMutSpec`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ClusterModelMutSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_temperature: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_max_output_tokens: Option<i32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClusterModelOrigin {
    StaticSpec,
    MutSpec,
    Discovered,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterModelEffectiveSpec {
    pub origin: ClusterModelOrigin,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    pub base_url: String,
    #[serde(default)]
    pub has_api_key: bool,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_temperature: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_max_output_tokens: Option<i32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capabilities: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owned_by: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DiscoveredClusterModelHint {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_name: Option<String>,
    pub base_url: String,
    #[serde(default)]
    pub has_api_key: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_temperature: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_max_output_tokens: Option<i32>,
    #[serde(default)]
    pub capabilities: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owned_by: Option<String>,
}

/// Externally immutable Cluster specification synced from `apiserver.toml`, env vars, and CLI startup flags.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterSpec {
    #[serde(default)]
    pub system_prompt: String,
    #[serde(default = "default_true")]
    pub auto_discover_models: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_model: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub providers: Vec<ClusterProviderSpec>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub models: BTreeMap<String, ClusterModelSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repositories: Vec<ExtensionRepoEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extensions: Vec<ClusterExtensionSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub interceptors: Vec<ClusterInterceptorSpec>,
    #[serde(default = "default_cluster_lease_ttl_ms")]
    pub lease_ttl_ms: u64,
}

impl Default for ClusterSpec {
    fn default() -> Self {
        Self {
            system_prompt: String::new(),
            auto_discover_models: true,
            default_model: None,
            providers: Vec::new(),
            models: BTreeMap::new(),
            repositories: Vec::new(),
            extensions: Vec::new(),
            interceptors: Vec::new(),
            lease_ttl_ms: DEFAULT_CLUSTER_LEASE_TTL_MS,
        }
    }
}

/// Externally editable & hot-updatable Cluster overrides persisted in `api-server` SQLite.
/// Collection fields use whole-field replacement semantics (`None` inherits `spec`, `Some` overrides `spec`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ClusterMutSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_discover_models: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models: Option<BTreeMap<String, ClusterModelMutSpec>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repositories: Option<Vec<ExtensionRepoEntry>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extensions: Option<Vec<ClusterExtensionSpec>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interceptors: Option<Vec<ClusterInterceptorSpec>>,
}

/// Externally immutable final effective Cluster configuration + runtime telemetry.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterStatus {
    #[serde(default)]
    pub effective_system_prompt: String,
    #[serde(default = "default_true")]
    pub effective_auto_discover_models: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_default_model: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub effective_models: BTreeMap<String, ClusterModelEffectiveSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub effective_repositories: Vec<ExtensionRepoEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub effective_extensions: Vec<ClusterExtensionSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub effective_interceptors: Vec<ClusterInterceptorSpec>,
    #[serde(default)]
    pub extension_revision: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub discovered_models: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_models_refreshed_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_models_error: Option<String>,
    #[serde(default)]
    pub ready_nodes: u32,
    #[serde(default)]
    pub total_nodes: u32,
}

impl Default for ClusterStatus {
    fn default() -> Self {
        Self {
            effective_system_prompt: String::new(),
            effective_auto_discover_models: true,
            effective_default_model: None,
            effective_models: BTreeMap::new(),
            effective_repositories: Vec::new(),
            effective_extensions: Vec::new(),
            effective_interceptors: Vec::new(),
            extension_revision: 0,
            discovered_models: Vec::new(),
            last_models_refreshed_at: None,
            last_models_error: None,
            ready_nodes: 0,
            total_nodes: 0,
        }
    }
}

fn find_provider_by_name<'a>(
    providers: &'a [ClusterProviderSpec],
    name: &str,
) -> Option<&'a ClusterProviderSpec> {
    let target = name.trim();
    providers
        .iter()
        .find(|p| p.name.as_deref().map(str::trim) == Some(target))
}

fn find_provider_by_base_url<'a>(
    providers: &'a [ClusterProviderSpec],
    url: &str,
) -> Option<&'a ClusterProviderSpec> {
    let norm = url.trim().trim_end_matches('/');
    providers
        .iter()
        .find(|p| p.base_url.trim().trim_end_matches('/') == norm)
}

impl ClusterStatus {
    pub fn apply_merged_config(
        &mut self,
        spec: &ClusterSpec,
        mut_spec: &ClusterMutSpec,
        discovered: &[DiscoveredClusterModelHint],
        has_global_api_key: bool,
    ) {
        self.effective_system_prompt = mut_spec
            .system_prompt
            .clone()
            .unwrap_or_else(|| spec.system_prompt.clone());
        let auto_disc = mut_spec
            .auto_discover_models
            .unwrap_or(spec.auto_discover_models);
        self.effective_auto_discover_models = auto_disc;
        self.effective_repositories = mut_spec
            .repositories
            .clone()
            .unwrap_or_else(|| spec.repositories.clone());
        self.effective_extensions = mut_spec
            .extensions
            .clone()
            .unwrap_or_else(|| spec.extensions.clone());
        self.effective_interceptors = mut_spec
            .interceptors
            .clone()
            .unwrap_or_else(|| spec.interceptors.clone());

        let disc_by_id: BTreeMap<&str, &DiscoveredClusterModelHint> =
            discovered.iter().map(|d| (d.id.as_str(), d)).collect();

        let mut merged_models = BTreeMap::new();
        for (id, sm) in &spec.models {
            let dm = disc_by_id.get(id.as_str()).copied();
            merged_models.insert(
                id.clone(),
                ClusterModelEffectiveSpec {
                    origin: ClusterModelOrigin::StaticSpec,
                    provider: dm.and_then(|d| d.provider_name.clone()),
                    base_url: sm.base_url.clone(),
                    has_api_key: sm.has_api_key,
                    enabled: true,
                    default_temperature: sm.default_temperature,
                    default_max_output_tokens: sm.default_max_output_tokens,
                    capabilities: dm.map(|d| d.capabilities.clone()).unwrap_or_default(),
                    owned_by: dm.and_then(|d| d.owned_by.clone()),
                },
            );
        }

        if let Some(ref ov_map) = mut_spec.models {
            for (id, ov) in ov_map {
                let sm = spec.models.get(id);
                let dm = disc_by_id.get(id.as_str()).copied();
                let enabled = ov.enabled.unwrap_or(true);
                let mut provider_name = ov.provider.clone();
                let (base_url, has_api_key, fallback_temp, fallback_max_tokens) =
                    if let Some(ref pname) = ov.provider {
                        if let Some(p) = find_provider_by_name(&spec.providers, pname) {
                            (
                                p.base_url.clone(),
                                p.has_api_key,
                                p.default_temperature,
                                p.default_max_output_tokens,
                            )
                        } else {
                            (String::new(), has_global_api_key, None, None)
                        }
                    } else if let Some(ref raw_url) = ov.base_url {
                        let norm = raw_url.trim().trim_end_matches('/');
                        if let Some(sm_hit) =
                            sm.filter(|m| m.base_url.trim().trim_end_matches('/') == norm)
                        {
                            (
                                raw_url.clone(),
                                sm_hit.has_api_key,
                                sm_hit.default_temperature,
                                sm_hit.default_max_output_tokens,
                            )
                        } else if let Some(p_hit) = find_provider_by_base_url(&spec.providers, norm)
                        {
                            provider_name = p_hit.name.clone();
                            (
                                raw_url.clone(),
                                p_hit.has_api_key,
                                p_hit.default_temperature,
                                p_hit.default_max_output_tokens,
                            )
                        } else {
                            (raw_url.clone(), has_global_api_key, None, None)
                        }
                    } else if let Some(sm_hit) = sm {
                        (
                            sm_hit.base_url.clone(),
                            sm_hit.has_api_key,
                            sm_hit.default_temperature,
                            sm_hit.default_max_output_tokens,
                        )
                    } else if let Some(dm_hit) = dm {
                        provider_name = dm_hit.provider_name.clone();
                        (
                            dm_hit.base_url.clone(),
                            dm_hit.has_api_key,
                            dm_hit.default_temperature,
                            dm_hit.default_max_output_tokens,
                        )
                    } else {
                        (String::new(), false, None, None)
                    };

                merged_models.insert(
                    id.clone(),
                    ClusterModelEffectiveSpec {
                        origin: ClusterModelOrigin::MutSpec,
                        provider: provider_name,
                        base_url,
                        has_api_key,
                        enabled,
                        default_temperature: ov.default_temperature.or(fallback_temp),
                        default_max_output_tokens: ov
                            .default_max_output_tokens
                            .or(fallback_max_tokens),
                        capabilities: dm.map(|d| d.capabilities.clone()).unwrap_or_default(),
                        owned_by: dm.and_then(|d| d.owned_by.clone()),
                    },
                );
            }
        }

        if auto_disc {
            self.discovered_models = discovered.iter().map(|d| d.id.clone()).collect();
            for dm in discovered {
                merged_models
                    .entry(dm.id.clone())
                    .or_insert_with(|| ClusterModelEffectiveSpec {
                        origin: ClusterModelOrigin::Discovered,
                        provider: dm.provider_name.clone(),
                        base_url: dm.base_url.clone(),
                        has_api_key: dm.has_api_key,
                        enabled: true,
                        default_temperature: dm.default_temperature,
                        default_max_output_tokens: dm.default_max_output_tokens,
                        capabilities: dm.capabilities.clone(),
                        owned_by: dm.owned_by.clone(),
                    });
            }
        } else {
            self.discovered_models.clear();
        }

        self.effective_models = merged_models;
        self.effective_default_model = mut_spec
            .default_model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| {
                spec.default_model
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
            })
            .or_else(|| {
                self.effective_models
                    .iter()
                    .find(|(_, m)| m.enabled)
                    .map(|(id, _)| id.clone())
            });
    }

    pub fn active_model_ids(&self) -> Vec<String> {
        self.effective_models
            .iter()
            .filter(|(_, m)| m.enabled)
            .map(|(id, _)| id.clone())
            .collect()
    }
}
