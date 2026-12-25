pub use crate::config::*;
use crate::store::{ClusterModelSnapshot, SqliteStore, StoreError};
use chrono::{DateTime, Utc};
use ragents_protocol::{
    ClusterModelInfo, ClusterModelSource, ClusterModelsResponse, DiscoveredClusterModelHint,
    NodeId, NodePhase, ResolvedModelProvider, DEFAULT_CLUSTER_LEASE_TTL_MS,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::RwLock;
use std::time::Duration;
use thiserror::Error;

#[derive(Debug, Error)]
#[error("model discovery failed: {0}")]
pub struct RefreshModelsError(pub String);

#[derive(Debug, Default)]
struct CatalogState {
    discovered: BTreeMap<String, DiscoveredModelMeta>,
    last_refreshed_at: Option<DateTime<Utc>>,
    last_error: Option<String>,
}

pub struct ClusterModelCatalog {
    config: ApiserverConfig,
    state: RwLock<CatalogState>,
    lease_ttl_ms: AtomicU64,
    refresh_lock: tokio::sync::Mutex<()>,
}

impl ClusterModelCatalog {
    pub fn from_config(config: ApiserverConfig) -> Self {
        Self {
            config,
            state: RwLock::new(CatalogState::default()),
            lease_ttl_ms: AtomicU64::new(DEFAULT_CLUSTER_LEASE_TTL_MS),
            refresh_lock: tokio::sync::Mutex::new(()),
        }
    }

    pub fn from_env() -> Self {
        Self::from_config(ApiserverConfig::load_from_env())
    }

    pub fn extensions_config(&self) -> &ApiserverExtensionsConfig {
        &self.config.extensions
    }

    pub fn effective_default_model(&self) -> Option<String> {
        if let Some(ref d) = self.config.default_model {
            if !d.trim().is_empty() {
                return Some(d.clone());
            }
        }
        let guard = self.state.read().expect("catalog rwlock poisoned");
        self.config
            .models
            .keys()
            .next()
            .cloned()
            .or_else(|| guard.discovered.keys().next().cloned())
    }

    pub fn effective_default_model_for_store(&self, store: Option<&SqliteStore>) -> Option<String> {
        if let Some(st) = store {
            if let Ok(cluster) = st.get_cluster() {
                return cluster.status.effective_default_model;
            }
        }
        self.effective_default_model()
    }

    pub fn snapshot(&self) -> ClusterModelSnapshot {
        let guard = self.state.read().expect("catalog rwlock poisoned");
        let mut ids = BTreeSet::new();
        for id in self.config.models.keys() {
            ids.insert(id.clone());
        }
        for id in guard.discovered.keys() {
            ids.insert(id.clone());
        }
        let default_model = self
            .config
            .default_model
            .clone()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| ids.iter().next().cloned());
        ClusterModelSnapshot {
            default_model,
            model_ids: ids.into_iter().collect(),
        }
    }

    fn discovered_hints_from_state(
        &self,
    ) -> (
        Vec<DiscoveredClusterModelHint>,
        Option<DateTime<Utc>>,
        Option<String>,
    ) {
        let guard = self.state.read().expect("catalog rwlock poisoned");
        let hints = guard
            .discovered
            .values()
            .map(|meta| DiscoveredClusterModelHint {
                id: meta.id.clone(),
                provider_name: meta.provider.name.clone(),
                base_url: meta.provider.base_url.clone(),
                has_api_key: !resolve_key(
                    meta.provider.api_key.as_deref(),
                    meta.provider.api_key_env.as_deref(),
                )
                .is_empty(),
                default_temperature: meta.provider.default_temperature,
                default_max_output_tokens: meta.provider.default_max_output_tokens,
                capabilities: meta.capabilities.clone(),
                owned_by: meta.owned_by.clone(),
            })
            .collect();
        (hints, guard.last_refreshed_at, guard.last_error.clone())
    }

    pub fn sync_into_store(&self, store: &SqliteStore) -> Vec<ragents_protocol::Node> {
        let ttl = self.lease_ttl_ms.load(Ordering::Relaxed);
        self.sync_into_store_with_ttl(store, ttl)
    }

    pub fn sync_into_store_with_ttl(
        &self,
        store: &SqliteStore,
        lease_ttl_ms: u64,
    ) -> Vec<ragents_protocol::Node> {
        self.lease_ttl_ms.store(lease_ttl_ms, Ordering::Relaxed);
        let (system_prompt, auto_discover, default_model, providers, models, has_global_api_key) =
            self.config.to_sanitized_parts();
        let (hints, last_refreshed_at, last_error) = self.discovered_hints_from_state();
        store
            .sync_cluster_catalog_spec(
                system_prompt,
                auto_discover,
                default_model,
                providers,
                models,
                lease_ttl_ms,
                &hints,
                has_global_api_key,
                last_refreshed_at,
                last_error,
            )
            .map(|(_, nodes)| nodes)
            .unwrap_or_default()
    }

    pub fn clear_discovered_cache(&self) {
        let mut guard = self.state.write().expect("catalog rwlock poisoned");
        guard.discovered.clear();
        guard.last_error = None;
    }

    fn resolve_secrets_for_effective_model(
        &self,
        target_id: &str,
        eff: &ragents_protocol::ClusterModelEffectiveSpec,
    ) -> (String, BTreeMap<String, String>) {
        if let Some(ref pname) = eff.provider {
            let trimmed = pname.trim();
            if let Some(p) = self
                .config
                .providers
                .iter()
                .find(|p| p.name.as_deref().map(str::trim) == Some(trimmed))
            {
                return (
                    resolve_key(p.api_key.as_deref(), p.api_key_env.as_deref()),
                    p.extra_headers.clone(),
                );
            }
        }
        let norm_url = eff.base_url.trim().trim_end_matches('/');
        if let Some(cfg_model) = self.config.models.get(target_id) {
            if cfg_model.base_url.trim().trim_end_matches('/') == norm_url {
                return (
                    resolve_key(
                        cfg_model.api_key.as_deref(),
                        cfg_model.api_key_env.as_deref(),
                    ),
                    cfg_model.extra_headers.clone(),
                );
            }
        }
        if let Some(p) = self
            .config
            .providers
            .iter()
            .find(|p| p.base_url.trim().trim_end_matches('/') == norm_url)
        {
            return (
                resolve_key(p.api_key.as_deref(), p.api_key_env.as_deref()),
                p.extra_headers.clone(),
            );
        }
        let guard = self.state.read().expect("catalog rwlock poisoned");
        if let Some(meta) = guard.discovered.get(target_id) {
            if meta.provider.base_url.trim().trim_end_matches('/') == norm_url {
                return (
                    resolve_key(
                        meta.provider.api_key.as_deref(),
                        meta.provider.api_key_env.as_deref(),
                    ),
                    meta.provider.extra_headers.clone(),
                );
            }
        }
        (resolve_key(None, None), BTreeMap::new())
    }

    pub fn resolve_provider(&self, requested_model: Option<&str>) -> Option<ResolvedModelProvider> {
        self.resolve_provider_for_store(None, requested_model)
    }

    pub fn resolve_provider_for_store(
        &self,
        store: Option<&SqliteStore>,
        requested_model: Option<&str>,
    ) -> Option<ResolvedModelProvider> {
        if let Some(st) = store {
            if let Ok(cluster) = st.get_cluster() {
                let target_id = requested_model
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .or_else(|| cluster.status.effective_default_model.clone())?;
                let eff = cluster.status.effective_models.get(&target_id)?;
                if !eff.enabled || eff.base_url.trim().is_empty() {
                    return None;
                }
                let (api_key, extra_headers) =
                    self.resolve_secrets_for_effective_model(&target_id, eff);
                return Some(ResolvedModelProvider {
                    model_id: target_id,
                    base_url: eff.base_url.clone(),
                    api_key,
                    extra_headers,
                    default_temperature: eff.default_temperature,
                    default_max_output_tokens: eff.default_max_output_tokens,
                });
            }
        }

        let default_model = self.effective_default_model();
        let target_id = requested_model
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or(default_model)?;

        if let Some(cfg_model) = self.config.models.get(&target_id) {
            return Some(ResolvedModelProvider {
                model_id: target_id,
                base_url: cfg_model.base_url.clone(),
                api_key: resolve_key(
                    cfg_model.api_key.as_deref(),
                    cfg_model.api_key_env.as_deref(),
                ),
                extra_headers: cfg_model.extra_headers.clone(),
                default_temperature: cfg_model.default_temperature,
                default_max_output_tokens: cfg_model.default_max_output_tokens,
            });
        }

        let guard = self.state.read().expect("catalog rwlock poisoned");
        guard
            .discovered
            .get(&target_id)
            .map(|meta| ResolvedModelProvider {
                model_id: target_id,
                base_url: meta.provider.base_url.clone(),
                api_key: resolve_key(
                    meta.provider.api_key.as_deref(),
                    meta.provider.api_key_env.as_deref(),
                ),
                extra_headers: meta.provider.extra_headers.clone(),
                default_temperature: meta.provider.default_temperature,
                default_max_output_tokens: meta.provider.default_max_output_tokens,
            })
    }

    pub fn list_models(&self, store: &SqliteStore) -> Result<ClusterModelsResponse, StoreError> {
        let cluster = store.get_cluster()?;
        let nodes = store.list_nodes()?;
        let ready_cluster_nodes: Vec<NodeId> = nodes
            .iter()
            .filter(|n| n.status.phase == NodePhase::Ready && n.status.use_cluster_models)
            .map(|n| NodeId::new(n.metadata.id.clone()))
            .collect();

        let mut local_by_model: BTreeMap<String, Vec<NodeId>> = BTreeMap::new();
        for node in &nodes {
            if node.status.phase == NodePhase::Ready {
                let nid = NodeId::new(node.metadata.id.clone());
                for m in &node.status.local_models {
                    local_by_model
                        .entry(m.clone())
                        .or_default()
                        .push(nid.clone());
                }
            }
        }

        let default_model = cluster.status.effective_default_model.clone();
        let mut all_ids = BTreeSet::new();
        for (id, entry) in &cluster.status.effective_models {
            if entry.enabled {
                all_ids.insert(id.clone());
            }
        }
        for id in local_by_model.keys() {
            all_ids.insert(id.clone());
        }

        let mut models = Vec::with_capacity(all_ids.len());
        for id in all_ids {
            let eff = cluster
                .status
                .effective_models
                .get(&id)
                .filter(|m| m.enabled);
            let in_cluster = eff.is_some();
            let local_nodes = local_by_model.get(&id).cloned().unwrap_or_default();

            let source = match (in_cluster, !local_nodes.is_empty()) {
                (true, true) => ClusterModelSource::ClusterAndNodeLocal,
                (true, false) => ClusterModelSource::Cluster,
                (false, true) => ClusterModelSource::NodeLocal,
                (false, false) => continue,
            };

            let mut avail_set: BTreeSet<NodeId> = local_nodes.into_iter().collect();
            if in_cluster {
                for nid in &ready_cluster_nodes {
                    avail_set.insert(nid.clone());
                }
            }

            models.push(ClusterModelInfo {
                is_default: default_model.as_deref() == Some(id.as_str()),
                id,
                source,
                available_on_nodes: avail_set.into_iter().collect(),
                capabilities: eff.map(|m| m.capabilities.clone()).unwrap_or_default(),
                owned_by: eff.and_then(|m| m.owned_by.clone()),
                default_temperature: eff.and_then(|m| m.default_temperature),
                default_max_output_tokens: eff.and_then(|m| m.default_max_output_tokens),
            });
        }

        Ok(ClusterModelsResponse {
            default_model,
            models,
            last_refreshed_at: cluster.status.last_models_refreshed_at,
            last_error: cluster.status.last_models_error,
        })
    }

    pub async fn refresh(
        &self,
        store: Option<&SqliteStore>,
    ) -> Result<ClusterModelsResponse, RefreshModelsError> {
        let (resp, _) = self.refresh_with_updated_nodes(store).await?;
        Ok(resp)
    }

    pub async fn refresh_with_updated_nodes(
        &self,
        store: Option<&SqliteStore>,
    ) -> Result<(ClusterModelsResponse, Vec<ragents_protocol::Node>), RefreshModelsError> {
        let _guard = self.refresh_lock.lock().await;

        let auto_discover = if let Some(st) = store {
            let _ = self.sync_into_store(st);
            st.get_cluster()
                .map(|c| c.status.effective_auto_discover_models)
                .unwrap_or(self.config.auto_discover_models)
        } else {
            self.config.auto_discover_models
        };

        let mut provider_map: BTreeMap<String, ApiserverProviderConfig> = BTreeMap::new();
        if auto_discover {
            for p in &self.config.providers {
                let key = p.base_url.trim().trim_end_matches('/').to_string();
                if key.is_empty() || key.starts_with("${") || key.contains(".internal") {
                    continue;
                }
                provider_map.entry(key).or_insert_with(|| p.clone());
            }
            for m in self.config.models.values() {
                let key = m.base_url.trim().trim_end_matches('/').to_string();
                if key.is_empty() || key.starts_with("${") || key.contains(".internal") {
                    continue;
                }
                provider_map
                    .entry(key)
                    .or_insert_with(|| ApiserverProviderConfig {
                        name: None,
                        base_url: m.base_url.clone(),
                        api_key: m.api_key.clone(),
                        api_key_env: m.api_key_env.clone(),
                        extra_headers: m.extra_headers.clone(),
                        default_temperature: m.default_temperature,
                        default_max_output_tokens: m.default_max_output_tokens,
                    });
            }
        }

        let has_global_api_key = !resolve_key(None, None).is_empty();
        if provider_map.is_empty() {
            let now = Utc::now();
            {
                let mut state = self.state.write().expect("catalog rwlock poisoned");
                if !auto_discover {
                    state.discovered.clear();
                }
                state.last_refreshed_at = Some(now);
                state.last_error = None;
            }
            if let Some(st) = store {
                let (hints, _, _) = self.discovered_hints_from_state();
                let (_, updated_nodes) = st
                    .update_cluster_discovery_state(&hints, has_global_api_key, Some(now), None)
                    .map_err(|e| RefreshModelsError(e.to_string()))?;
                let resp = self
                    .list_models(st)
                    .map_err(|e| RefreshModelsError(e.to_string()))?;
                return Ok((resp, updated_nodes));
            }
            return Ok((ClusterModelsResponse::default(), Vec::new()));
        }

        let http_client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(|e| RefreshModelsError(format!("failed to build HTTP client: {e}")))?;

        let mut discovered: BTreeMap<String, DiscoveredModelMeta> = BTreeMap::new();
        let mut succeeded_providers = 0usize;
        let mut errors: Vec<String> = Vec::new();

        for (base_trimmed, provider) in provider_map {
            let api_key = resolve_key(provider.api_key.as_deref(), provider.api_key_env.as_deref());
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

            let mut last_provider_err = None;
            let mut provider_ok = false;

            for url in candidate_urls {
                let mut req = http_client.get(&url);
                if !api_key.is_empty() {
                    req = req.bearer_auth(&api_key);
                }
                for (hk, hv) in &provider.extra_headers {
                    req = req.header(hk, hv);
                }

                let resp = match req.send().await {
                    Ok(r) => r,
                    Err(e) => {
                        last_provider_err = Some(format!("{url}: {e}"));
                        continue;
                    }
                };
                if !resp.status().is_success() {
                    let status = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    last_provider_err = Some(format!("{url}: HTTP {status} {body}"));
                    continue;
                }
                let json_val = match resp.json::<serde_json::Value>().await {
                    Ok(v) => v,
                    Err(e) => {
                        last_provider_err = Some(format!("{url}: invalid JSON: {e}"));
                        continue;
                    }
                };

                let entries = extract_models_from_v1_models_json(&json_val, &provider);
                for entry in entries {
                    discovered.entry(entry.id.clone()).or_insert(entry);
                }
                provider_ok = true;
                break;
            }

            if provider_ok {
                succeeded_providers += 1;
            } else if let Some(err) = last_provider_err {
                errors.push(err);
            }
        }

        if succeeded_providers == 0 && !errors.is_empty() {
            let joined = errors.join("; ");
            {
                let mut state = self.state.write().expect("catalog rwlock poisoned");
                state.last_error = Some(joined.clone());
            }
            if let Some(st) = store {
                let (hints, last_refreshed_at, _) = self.discovered_hints_from_state();
                let _ = st.update_cluster_discovery_state(
                    &hints,
                    has_global_api_key,
                    last_refreshed_at,
                    Some(joined.clone()),
                );
            }
            return Err(RefreshModelsError(joined));
        }

        let now = Utc::now();
        let err_opt = if errors.is_empty() {
            None
        } else {
            Some(errors.join("; "))
        };
        {
            let mut state = self.state.write().expect("catalog rwlock poisoned");
            state.discovered = discovered;
            state.last_refreshed_at = Some(now);
            state.last_error = err_opt.clone();
        }

        if let Some(st) = store {
            let (hints, _, _) = self.discovered_hints_from_state();
            let (_, updated_nodes) = st
                .update_cluster_discovery_state(&hints, has_global_api_key, Some(now), err_opt)
                .map_err(|e| RefreshModelsError(e.to_string()))?;
            let resp = self
                .list_models(st)
                .map_err(|e| RefreshModelsError(e.to_string()))?;
            Ok((resp, updated_nodes))
        } else {
            Ok((ClusterModelsResponse::default(), Vec::new()))
        }
    }
}
