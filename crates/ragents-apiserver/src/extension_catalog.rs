use crate::models::{
    ApiserverExtensionsConfig, ApiserverInstallExtensionConfig, ApiserverInstallInterceptorConfig,
};
use crate::store::{SqliteStore, StoreError};
use ragents_protocol::*;
use sha2::{Digest, Sha256};
use std::path::Path;
use std::time::Duration;
use thiserror::Error;
use url::Url;

#[derive(Debug, Error)]
pub enum ExtensionCatalogError {
    #[error("store error: {0}")]
    Store(#[from] StoreError),
    #[error("validation error: {0}")]
    Validation(#[from] ProtocolValidationError),
    #[error("registry fetch error: {0}")]
    Fetch(String),
    #[error("registry parse error: {0}")]
    Parse(String),
    #[error("bad request: {0}")]
    BadRequest(String),
}

#[derive(Clone)]
pub struct ClusterExtensionCatalog {
    http: reqwest::Client,
}

impl Default for ClusterExtensionCatalog {
    fn default() -> Self {
        Self::new()
    }
}

impl ClusterExtensionCatalog {
    pub fn new() -> Self {
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self { http }
    }

    async fn fetch_text(&self, source: &str) -> Result<String, ExtensionCatalogError> {
        let trimmed = source.trim();
        if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
            let resp = self
                .http
                .get(trimmed)
                .send()
                .await
                .map_err(|e| ExtensionCatalogError::Fetch(format!("GET {trimmed}: {e}")))?;
            if !resp.status().is_success() {
                return Err(ExtensionCatalogError::Fetch(format!(
                    "GET {trimmed} returned HTTP {}",
                    resp.status()
                )));
            }
            return resp
                .text()
                .await
                .map_err(|e| ExtensionCatalogError::Fetch(format!("read {trimmed}: {e}")));
        }

        let local_path = if let Some(rest) = trimmed.strip_prefix("file://") {
            Path::new(rest).to_path_buf()
        } else {
            Path::new(trimmed).to_path_buf()
        };
        std::fs::read_to_string(&local_path).map_err(|e| {
            ExtensionCatalogError::Fetch(format!("read '{}': {e}", local_path.display()))
        })
    }

    pub async fn fetch_collection(
        &self,
        source: &str,
    ) -> Result<RepoCollectionSpec, ExtensionCatalogError> {
        let raw = self.fetch_text(source).await?;
        let trimmed = raw.trim_start();
        let spec: RepoCollectionSpec = if trimmed.starts_with('{') {
            serde_json::from_str(&raw)
                .map_err(|e| ExtensionCatalogError::Parse(format!("collection JSON: {e}")))?
        } else {
            toml::from_str(&raw)
                .map_err(|e| ExtensionCatalogError::Parse(format!("collection TOML: {e}")))?
        };
        spec.validate()?;
        Ok(spec)
    }

    pub async fn fetch_index(
        &self,
        index_url: &str,
    ) -> Result<RegistryIndexJson, ExtensionCatalogError> {
        let raw = self.fetch_text(index_url).await?;
        let idx: RegistryIndexJson = serde_json::from_str(&raw).map_err(|e| {
            ExtensionCatalogError::Parse(format!("index JSON from '{index_url}': {e}"))
        })?;
        Ok(idx)
    }

    pub async fn fetch_package(
        &self,
        index_url: &str,
        package_path: &str,
    ) -> Result<RegistryPackageJson, ExtensionCatalogError> {
        let pkg_url = resolve_relative_source(index_url, package_path)?;
        let raw = self.fetch_text(&pkg_url).await?;
        let pkg: RegistryPackageJson = serde_json::from_str(&raw).map_err(|e| {
            ExtensionCatalogError::Parse(format!("package JSON from '{pkg_url}': {e}"))
        })?;
        Ok(pkg)
    }

    async fn resolve_package_version_from_repos(
        &self,
        store: &SqliteStore,
        id: &CanonicalExtensionId,
        version_req_str: Option<&str>,
    ) -> Result<(SemVer, RegistryPackageJson, RegistryPackageVersion, String), ExtensionCatalogError>
    {
        if id.is_local_dev() {
            return Err(ExtensionCatalogError::BadRequest(
                "cannot resolve 'local:' hot-debug extension from registry".to_string(),
            ));
        }
        let repos = store.list_extension_repos()?;
        let repo = repos
            .into_iter()
            .find(|r| r.name == id.repo && r.enabled)
            .ok_or_else(|| {
                ExtensionCatalogError::BadRequest(format!(
                    "extension repository '{}' is not configured or disabled",
                    id.repo
                ))
            })?;

        if !repo.allows_extension(&id.name) {
            return Err(ExtensionCatalogError::BadRequest(format!(
                "extension '{}' is excluded by repository '{}' allow/deny filter",
                id, repo.name
            )));
        }

        let index = self.fetch_index(&repo.index_url).await?;
        let summary = index.extensions.get(&id.name).ok_or_else(|| {
            ExtensionCatalogError::BadRequest(format!(
                "extension '{}' not found in repository '{}'",
                id.name, repo.name
            ))
        })?;

        let pkg = self
            .fetch_package(&repo.index_url, &summary.package_path)
            .await?;
        let req = match version_req_str {
            Some(s) if !s.trim().is_empty() => ExtensionVersionReq::parse(s)?,
            _ => ExtensionVersionReq::Latest,
        };
        let (ver, ver_meta) = pkg.resolve(&req)?;
        let ver_meta_cloned = ver_meta.clone();
        Ok((ver, pkg, ver_meta_cloned, repo.index_url))
    }

    pub async fn install_extension(
        &self,
        store: &SqliteStore,
        req: InstallClusterExtensionRequest,
    ) -> Result<InstallClusterExtensionResponse, ExtensionCatalogError> {
        if req.id.is_local_dev() {
            return Err(ExtensionCatalogError::BadRequest(
                "cannot install 'local:' extension into cluster catalog".to_string(),
            ));
        }

        let (spec, hint) = if let Some(wasm_url) = req.wasm_url.clone() {
            let sha = req.sha256.clone().ok_or_else(|| {
                ExtensionCatalogError::BadRequest(
                    "direct wasm_url installation requires sha256".to_string(),
                )
            })?;
            validate_sha256_hex(&sha)?;
            let version = req.version.unwrap_or(SemVer {
                major: 0,
                minor: 0,
                patch: 0,
            });
            let resolved_url = wasm_url;
            let spec = ClusterExtensionSpec {
                id: req.id.clone(),
                kind: ExtensionKind::SessionWasm,
                version,
                version_track: Some(version.to_string()),
                wasm_url: resolved_url,
                mirrors: req.mirrors,
                sha256: sha.to_ascii_lowercase(),
                wit_version: req.wit_version.unwrap_or_else(|| "^1.0.0".to_string()),
                enabled: req.enabled.unwrap_or(true),
                config: req.config.unwrap_or_else(|| serde_json::json!({})),
                allowed_dirs: req.allowed_dirs.unwrap_or_default(),
                filter_env: req.filter_env.unwrap_or_default(),
            };
            (spec, PermissionsHint::default())
        } else {
            let track = req
                .version_req
                .as_deref()
                .map(|s| ExtensionVersionReq::parse(s).map(|r| r.as_track_string()))
                .transpose()?
                .or_else(|| Some("latest".to_string()));
            let (ver, pkg, ver_meta, base_idx_url) = self
                .resolve_package_version_from_repos(store, &req.id, req.version_req.as_deref())
                .await?;
            if pkg.kind != ExtensionKind::SessionWasm {
                return Err(ExtensionCatalogError::BadRequest(format!(
                    "extension '{}' has kind {:?}; install it as an interceptor instead",
                    req.id, pkg.kind
                )));
            }
            validate_sha256_hex(&ver_meta.sha256)?;
            let mut merged_config = ver_meta.defaults.config.clone();
            if let Some(ref user_cfg) = req.config {
                json_merge_patch(&mut merged_config, user_cfg);
            }
            let wasm_url = resolve_relative_source(&base_idx_url, &ver_meta.wasm_url)?;
            let mut mirrors = Vec::with_capacity(ver_meta.mirrors.len() + req.mirrors.len());
            for m in ver_meta.mirrors.iter().chain(req.mirrors.iter()) {
                mirrors.push(resolve_relative_source(&base_idx_url, m)?);
            }
            let spec = ClusterExtensionSpec {
                id: req.id.clone(),
                kind: ExtensionKind::SessionWasm,
                version: ver,
                version_track: track,
                wasm_url,
                mirrors,
                sha256: ver_meta.sha256.to_ascii_lowercase(),
                wit_version: ver_meta.wit_version.clone(),
                enabled: req.enabled.unwrap_or(ver_meta.defaults.enabled),
                config: merged_config,
                allowed_dirs: req.allowed_dirs.unwrap_or_default(),
                filter_env: req.filter_env.unwrap_or_default(),
            };
            (spec, ver_meta.security.permissions_hint.clone())
        };

        let (saved, revision) = store.upsert_cluster_extension(spec)?;
        Ok(InstallClusterExtensionResponse {
            extension: saved,
            permissions_hint: hint,
            revision,
        })
    }

    pub async fn upgrade_extensions(
        &self,
        store: &SqliteStore,
        req: UpgradeClusterExtensionRequest,
    ) -> Result<UpgradeClusterExtensionResponse, ExtensionCatalogError> {
        let snap = store.get_cluster_extensions_snapshot()?;
        let targets: Vec<ClusterExtensionSpec> = match req.id {
            Some(ref target_id) => {
                let found = snap
                    .extensions
                    .into_iter()
                    .find(|e| &e.id == target_id)
                    .ok_or_else(|| {
                        StoreError::NotFound(format!("cluster extension '{target_id}'"))
                    })?;
                vec![found]
            }
            None => snap.extensions,
        };

        let repos = store.list_extension_repos()?;
        let mut upgraded = Vec::new();
        let mut skipped = Vec::new();
        let mut latest_rev = snap.revision;

        for mut ext in targets {
            let Some(repo) = repos.iter().find(|r| r.name == ext.id.repo && r.enabled) else {
                skipped.push(format!(
                    "{}: repository '{}' disabled or missing",
                    ext.id, ext.id.repo
                ));
                continue;
            };
            if !repo.allows_extension(&ext.id.name) {
                skipped.push(format!(
                    "{}: excluded by repository '{}' allow/deny filter",
                    ext.id, repo.name
                ));
                continue;
            }
            let index = self.fetch_index(&repo.index_url).await?;
            let Some(summary) = index.extensions.get(&ext.id.name) else {
                skipped.push(format!(
                    "{}: not found in repository '{}'",
                    ext.id, repo.name
                ));
                continue;
            };
            let pkg = self
                .fetch_package(&repo.index_url, &summary.package_path)
                .await?;
            let (new_ver, new_meta) =
                match pkg.resolve_upgrade(&ext.version, req.allow_major, req.to_latest) {
                    Ok(res) => res,
                    Err(e) => {
                        skipped.push(format!("{}: {e}", ext.id));
                        continue;
                    }
                };
            let resolved_url = resolve_relative_source(&repo.index_url, &new_meta.wasm_url)?;
            let new_sha = new_meta.sha256.to_ascii_lowercase();
            if new_ver == ext.version && new_sha == ext.sha256 {
                skipped.push(format!("{}: already at {}", ext.id, ext.version));
                continue;
            }
            validate_sha256_hex(&new_sha)?;
            ext.version = new_ver;
            ext.wasm_url = resolved_url;
            ext.mirrors = new_meta
                .mirrors
                .iter()
                .map(|m| resolve_relative_source(&repo.index_url, m))
                .collect::<Result<Vec<_>, _>>()?;
            ext.sha256 = new_sha;
            ext.wit_version = new_meta.wit_version.clone();
            let (saved, rev) = store.upsert_cluster_extension(ext)?;
            latest_rev = rev;
            upgraded.push(saved);
        }

        Ok(UpgradeClusterExtensionResponse {
            upgraded,
            skipped,
            revision: latest_rev,
        })
    }

    pub async fn upsert_interceptor(
        &self,
        store: &SqliteStore,
        req: UpsertClusterInterceptorRequest,
    ) -> Result<(ClusterInterceptorSpec, u64), ExtensionCatalogError> {
        if req.id.trim().is_empty() {
            return Err(ExtensionCatalogError::BadRequest(
                "interceptor id cannot be empty".to_string(),
            ));
        }

        let driver = if let Some(endpoint) = req.webhook_endpoint {
            ClusterInterceptorDriver::Webhook { endpoint }
        } else if let Some(wasm_url) = req.wasm_url {
            let sha = req.sha256.ok_or_else(|| {
                ExtensionCatalogError::BadRequest(
                    "direct wasm_url interceptor requires sha256".to_string(),
                )
            })?;
            validate_sha256_hex(&sha)?;
            let ext_id = req.extension_id.unwrap_or_else(|| {
                CanonicalExtensionId::default_repo(&req.id).unwrap_or_else(|_| {
                    CanonicalExtensionId {
                        repo: DEFAULT_EXTENSION_REPO.to_string(),
                        name: "interceptor".to_string(),
                    }
                })
            });
            ClusterInterceptorDriver::Wasm {
                extension_id: ext_id,
                version: req.version.unwrap_or(SemVer {
                    major: 0,
                    minor: 0,
                    patch: 0,
                }),
                wasm_url,
                mirrors: req.mirrors,
                sha256: sha.to_ascii_lowercase(),
                allowed_dirs: req.allowed_dirs,
            }
        } else if let Some(ext_id) = req.extension_id {
            let (ver, pkg, ver_meta, base_idx_url) = self
                .resolve_package_version_from_repos(store, &ext_id, req.version_req.as_deref())
                .await?;
            if pkg.kind != ExtensionKind::DaemonInterceptor {
                return Err(ExtensionCatalogError::BadRequest(format!(
                    "extension '{}' has kind {:?}, expected daemon_interceptor",
                    ext_id, pkg.kind
                )));
            }
            validate_sha256_hex(&ver_meta.sha256)?;
            let wasm_url = resolve_relative_source(&base_idx_url, &ver_meta.wasm_url)?;
            let mirrors = ver_meta
                .mirrors
                .iter()
                .map(|m| resolve_relative_source(&base_idx_url, m))
                .collect::<Result<Vec<_>, _>>()?;
            ClusterInterceptorDriver::Wasm {
                extension_id: ext_id,
                version: ver,
                wasm_url,
                mirrors,
                sha256: ver_meta.sha256.to_ascii_lowercase(),
                allowed_dirs: req.allowed_dirs,
            }
        } else {
            return Err(ExtensionCatalogError::BadRequest(
                "interceptor requires webhook_endpoint, wasm_url, or extension_id".to_string(),
            ));
        };

        let spec = ClusterInterceptorSpec {
            id: req.id,
            driver,
            hooks: req.hooks,
            priority: req.priority.unwrap_or(100),
            timeout_ms: req.timeout_ms.unwrap_or(2000),
            fail_policy: req.fail_policy.unwrap_or_default(),
            enabled: req.enabled.unwrap_or(true),
            config: req.config.unwrap_or_else(|| serde_json::json!({})),
        };
        let (saved, rev) = store.upsert_cluster_interceptor(spec)?;
        Ok((saved, rev))
    }

    pub async fn seed_from_config(
        &self,
        cfg: &ApiserverExtensionsConfig,
        store: &SqliteStore,
    ) -> Result<(), ExtensionCatalogError> {
        if cfg.is_empty() {
            return Ok(());
        }
        let hash = config_seed_hash(cfg)?;
        if store.get_config_seed_hash()?.as_deref() == Some(hash.as_str()) {
            return Ok(());
        }

        for coll_src in &cfg.repo_collections {
            let coll = self.fetch_collection(coll_src).await?;
            store.import_repo_collection(coll, false)?;
        }
        for repo in &cfg.repositories {
            store.upsert_extension_repo(repo.clone())?;
        }
        for ext_cfg in &cfg.install {
            let req = install_req_from_config(ext_cfg.clone());
            self.install_extension(store, req).await?;
        }
        for ic_cfg in &cfg.interceptors {
            let req = interceptor_req_from_config(ic_cfg.clone());
            self.upsert_interceptor(store, req).await?;
        }

        store.set_config_seed_hash(&hash)?;
        Ok(())
    }
}

fn install_req_from_config(cfg: ApiserverInstallExtensionConfig) -> InstallClusterExtensionRequest {
    let exact_ver = cfg.version.as_deref().and_then(|s| SemVer::parse(s).ok());
    InstallClusterExtensionRequest {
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

fn interceptor_req_from_config(
    cfg: ApiserverInstallInterceptorConfig,
) -> UpsertClusterInterceptorRequest {
    let exact_ver = cfg.version.as_deref().and_then(|s| SemVer::parse(s).ok());
    UpsertClusterInterceptorRequest {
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

fn canonicalize_json(val: &serde_json::Value) -> String {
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

fn config_seed_hash(cfg: &ApiserverExtensionsConfig) -> Result<String, ExtensionCatalogError> {
    let val = serde_json::to_value(cfg)
        .map_err(|e| ExtensionCatalogError::Parse(format!("serialize extensions config: {e}")))?;
    let canon = canonicalize_json(&val);
    let mut hasher = Sha256::new();
    hasher.update(canon.as_bytes());
    Ok(format!("{:x}", hasher.finalize()))
}

pub fn validate_sha256_hex(raw: &str) -> Result<(), ExtensionCatalogError> {
    let trimmed = raw.trim();
    if trimmed.len() != 64 || !trimmed.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(ExtensionCatalogError::BadRequest(format!(
            "invalid sha256 digest '{raw}' (expected 64 hex chars)"
        )));
    }
    Ok(())
}

pub fn resolve_relative_source(
    base_source: &str,
    rel_or_abs: &str,
) -> Result<String, ExtensionCatalogError> {
    let trimmed = rel_or_abs.trim();
    if trimmed.starts_with("http://")
        || trimmed.starts_with("https://")
        || trimmed.starts_with("file://")
    {
        return Ok(trimmed.to_string());
    }
    if base_source.starts_with("http://") || base_source.starts_with("https://") {
        let base_url = Url::parse(base_source).map_err(|e| {
            ExtensionCatalogError::BadRequest(format!("invalid base URL '{base_source}': {e}"))
        })?;
        let joined = base_url.join(trimmed).map_err(|e| {
            ExtensionCatalogError::BadRequest(format!(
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
