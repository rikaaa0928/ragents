use chrono::{DateTime, Utc};
use ragents_protocol::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};
use std::time::Duration;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CachedExtensionVersion {
    pub id: CanonicalExtensionId,
    pub kind: ExtensionKind,
    pub version: SemVer,
    pub sha256: String,
    pub size_bytes: u64,
    pub installed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct CacheIndexFile {
    #[serde(default = "default_schema_v1")]
    schema_version: u32,
    #[serde(default)]
    entries: Vec<CachedExtensionVersion>,
}

fn default_schema_v1() -> u32 {
    1
}

#[derive(Debug, Default)]
struct CacheState {
    entries: Vec<CachedExtensionVersion>,
    statuses: BTreeMap<String, NodeExtensionStatus>,
    desired_shas: HashSet<String>,
    desired_artifacts: HashMap<String, ResolvedExtensionArtifact>,
    active_pin_counts: HashMap<String, usize>,
}

struct ExtensionCacheInner {
    extensions_dir: PathBuf,
    blobs_dir: PathBuf,
    index_path: PathBuf,
    max_cached_versions: AtomicUsize,
    http: reqwest::Client,
    state: Mutex<CacheState>,
    inflight_locks: tokio::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

/// RAII pin guard keeping all `.wasm` blobs referenced by a running activation alive across
/// concurrent `SyncClusterExtensions` + `gc_old_versions` runs.
pub struct ActivationExtensionGuard {
    inner: Arc<ExtensionCacheInner>,
    shas: Vec<String>,
}

impl Drop for ActivationExtensionGuard {
    fn drop(&mut self) {
        if self.shas.is_empty() {
            return;
        }
        let mut guard = self
            .inner
            .state
            .lock()
            .expect("extension_cache state poisoned");
        for sha in &self.shas {
            if let Some(cnt) = guard.active_pin_counts.get_mut(sha) {
                *cnt = cnt.saturating_sub(1);
                if *cnt == 0 {
                    guard.active_pin_counts.remove(sha);
                }
            }
        }
    }
}

#[derive(Clone)]
pub struct ExtensionCacheManager {
    inner: Arc<ExtensionCacheInner>,
}

impl ExtensionCacheManager {
    pub fn new(extensions_dir: PathBuf, max_cached_versions: usize) -> Self {
        let blobs_dir = extensions_dir.join("blobs");
        let index_path = extensions_dir.join("index.json");
        let _ = std::fs::create_dir_all(&blobs_dir);

        let initial_entries = std::fs::read_to_string(&index_path)
            .ok()
            .and_then(|raw| serde_json::from_str::<CacheIndexFile>(&raw).ok())
            .map(|f| f.entries)
            .unwrap_or_default();

        let mut statuses = BTreeMap::new();
        for entry in &initial_entries {
            if blobs_dir.join(format!("{}.wasm", entry.sha256)).is_file() {
                statuses.insert(
                    entry.id.canonical_full(),
                    NodeExtensionStatus {
                        id: entry.id.clone(),
                        version: entry.version.to_string(),
                        sha256: entry.sha256.clone(),
                        state: NodeExtensionState::Ready,
                        error: None,
                    },
                );
            }
        }

        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(120))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());

        Self {
            inner: Arc::new(ExtensionCacheInner {
                extensions_dir,
                blobs_dir,
                index_path,
                max_cached_versions: AtomicUsize::new(max_cached_versions),
                http,
                state: Mutex::new(CacheState {
                    entries: initial_entries,
                    statuses,
                    ..Default::default()
                }),
                inflight_locks: tokio::sync::Mutex::new(HashMap::new()),
            }),
        }
    }

    pub fn extensions_dir(&self) -> &Path {
        &self.inner.extensions_dir
    }

    pub fn set_max_cached_versions(&self, max: usize) {
        self.inner.max_cached_versions.store(max, Ordering::Relaxed);
    }

    pub fn blobs_dir(&self) -> &Path {
        &self.inner.blobs_dir
    }

    pub fn blob_path_for_sha(&self, sha256: &str) -> PathBuf {
        self.inner
            .blobs_dir
            .join(format!("{}.wasm", sha256.trim().to_ascii_lowercase()))
    }

    pub fn statuses(&self) -> Vec<NodeExtensionStatus> {
        let guard = self
            .inner
            .state
            .lock()
            .expect("extension_cache state poisoned");
        guard.statuses.values().cloned().collect()
    }

    pub fn list_cached_entries(&self) -> Vec<CachedExtensionVersion> {
        let guard = self
            .inner
            .state
            .lock()
            .expect("extension_cache state poisoned");
        guard.entries.clone()
    }

    async fn per_sha_lock(&self, sha256: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut map = self.inner.inflight_locks.lock().await;
        map.entry(sha256.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    pub async fn ensure_artifact(
        &self,
        art: &ResolvedExtensionArtifact,
    ) -> Result<PathBuf, String> {
        let expected_sha = art.sha256.trim().to_ascii_lowercase();
        if expected_sha.len() != 64 || !expected_sha.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(format!(
                "invalid sha256 '{}' for extension '{}'",
                art.sha256, art.id
            ));
        }

        let lock = self.per_sha_lock(&expected_sha).await;
        let _guard = lock.lock().await;

        let target_path = self.blob_path_for_sha(&expected_sha);
        if target_path.is_file() {
            // Verify on-disk blob integrity if not yet tracked in our index
            let known_valid = {
                let st = self
                    .inner
                    .state
                    .lock()
                    .expect("extension_cache state poisoned");
                st.entries
                    .iter()
                    .any(|e| e.sha256 == expected_sha && e.id == art.id)
            };
            if known_valid {
                let mut guard = self
                    .inner
                    .state
                    .lock()
                    .expect("extension_cache state poisoned");
                guard.statuses.insert(
                    art.id.canonical_full(),
                    NodeExtensionStatus {
                        id: art.id.clone(),
                        version: art.version.to_string(),
                        sha256: expected_sha.clone(),
                        state: NodeExtensionState::Ready,
                        error: None,
                    },
                );
                return Ok(target_path);
            }
            if let Ok(bytes) = std::fs::read(&target_path) {
                if sha256_hex(&bytes) == expected_sha {
                    self.record_installed_entry(art, &expected_sha, bytes.len() as u64);
                    return Ok(target_path);
                }
                let _ = std::fs::remove_file(&target_path);
            }
        }

        let _ = std::fs::create_dir_all(&self.inner.blobs_dir);

        let mut sources = Vec::with_capacity(1 + art.mirrors.len());
        sources.push(art.wasm_url.as_str());
        for m in &art.mirrors {
            sources.push(m.as_str());
        }

        let mut last_err = String::new();
        let mut downloaded_bytes: Option<Vec<u8>> = None;
        for src in sources {
            match self.fetch_bytes(src).await {
                Ok(bytes) => {
                    let actual_sha = sha256_hex(&bytes);
                    if actual_sha != expected_sha {
                        last_err = format!(
                            "sha256 mismatch from '{}': expected {}, got {}",
                            src, expected_sha, actual_sha
                        );
                        continue;
                    }
                    downloaded_bytes = Some(bytes);
                    break;
                }
                Err(err) => {
                    last_err = err;
                }
            }
        }

        let Some(bytes) = downloaded_bytes else {
            let err_msg = if last_err.is_empty() {
                format!("no download source available for '{}'", art.id)
            } else {
                last_err
            };
            self.record_failed_status(art, &expected_sha, err_msg.clone());
            return Err(err_msg);
        };

        let part_path = self
            .inner
            .blobs_dir
            .join(format!("{expected_sha}.wasm.part.{}", Uuid::now_v7()));
        std::fs::write(&part_path, &bytes).map_err(|e| {
            let msg = format!("failed to write temp blob '{}': {e}", part_path.display());
            self.record_failed_status(art, &expected_sha, msg.clone());
            msg
        })?;
        std::fs::rename(&part_path, &target_path).map_err(|e| {
            let _ = std::fs::remove_file(&part_path);
            let msg = format!("failed to finalize blob '{}': {e}", target_path.display());
            self.record_failed_status(art, &expected_sha, msg.clone());
            msg
        })?;

        self.record_installed_entry(art, &expected_sha, bytes.len() as u64);
        Ok(target_path)
    }

    async fn fetch_bytes(&self, source: &str) -> Result<Vec<u8>, String> {
        let trimmed = source.trim();
        if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
            let resp = self
                .inner
                .http
                .get(trimmed)
                .send()
                .await
                .map_err(|e| format!("GET {trimmed}: {e}"))?;
            if !resp.status().is_success() {
                return Err(format!("GET {trimmed} returned HTTP {}", resp.status()));
            }
            let bytes = resp
                .bytes()
                .await
                .map_err(|e| format!("read body from {trimmed}: {e}"))?;
            return Ok(bytes.to_vec());
        }

        let local_path = if let Some(rest) = trimmed.strip_prefix("file://") {
            PathBuf::from(rest)
        } else {
            PathBuf::from(trimmed)
        };
        std::fs::read(&local_path)
            .map_err(|e| format!("read local artifact '{}': {e}", local_path.display()))
    }

    fn record_installed_entry(
        &self,
        art: &ResolvedExtensionArtifact,
        sha256: &str,
        size_bytes: u64,
    ) {
        let mut guard = self
            .inner
            .state
            .lock()
            .expect("extension_cache state poisoned");
        let now = Utc::now();
        if let Some(existing) = guard
            .entries
            .iter_mut()
            .find(|e| e.id == art.id && e.sha256 == sha256)
        {
            existing.version = art.version;
            existing.size_bytes = size_bytes;
            existing.installed_at = now;
        } else {
            guard.entries.push(CachedExtensionVersion {
                id: art.id.clone(),
                kind: art.kind,
                version: art.version,
                sha256: sha256.to_string(),
                size_bytes,
                installed_at: now,
            });
        }
        guard.statuses.insert(
            art.id.canonical_full(),
            NodeExtensionStatus {
                id: art.id.clone(),
                version: art.version.to_string(),
                sha256: sha256.to_string(),
                state: NodeExtensionState::Ready,
                error: None,
            },
        );
        self.save_index_locked(&guard.entries);
    }

    fn record_failed_status(&self, art: &ResolvedExtensionArtifact, sha256: &str, error: String) {
        let mut guard = self
            .inner
            .state
            .lock()
            .expect("extension_cache state poisoned");
        guard.statuses.insert(
            art.id.canonical_full(),
            NodeExtensionStatus {
                id: art.id.clone(),
                version: art.version.to_string(),
                sha256: sha256.to_string(),
                state: NodeExtensionState::Failed,
                error: Some(error),
            },
        );
    }

    fn save_index_locked(&self, entries: &[CachedExtensionVersion]) {
        let file = CacheIndexFile {
            schema_version: 1,
            entries: entries.to_vec(),
        };
        if let Ok(json_str) = serde_json::to_string_pretty(&file) {
            let tmp = self
                .inner
                .extensions_dir
                .join(format!("index.json.part.{}", Uuid::now_v7()));
            if std::fs::write(&tmp, json_str).is_ok() {
                let _ = std::fs::rename(&tmp, &self.inner.index_path);
            }
        }
    }

    /// Synchronizes all cluster/node desired artifacts into cache, updates live statuses,
    /// and evicts excess inactive versions beyond `max_cached_versions`.
    pub async fn sync_artifacts(&self, artifacts: &[ResolvedExtensionArtifact]) {
        self.sync_artifacts_without_gc(artifacts).await;
        self.gc_old_versions();
    }

    /// Downloads/verifies all desired artifacts and updates `desired_shas` & `statuses`
    /// without running `gc_old_versions` yet (allowing callers to swap snapshots before GC).
    pub async fn sync_artifacts_without_gc(&self, artifacts: &[ResolvedExtensionArtifact]) {
        {
            let mut guard = self
                .inner
                .state
                .lock()
                .expect("extension_cache state poisoned");
            guard.desired_shas = artifacts
                .iter()
                .map(|a| a.sha256.trim().to_ascii_lowercase())
                .collect();
            guard.desired_artifacts = artifacts
                .iter()
                .map(|a| (a.sha256.trim().to_ascii_lowercase(), a.clone()))
                .collect();
            let desired_ids: HashSet<String> =
                artifacts.iter().map(|a| a.id.canonical_full()).collect();
            guard.statuses.retain(|k, _| desired_ids.contains(k));
            for art in artifacts {
                let sha = art.sha256.trim().to_ascii_lowercase();
                if !self.blob_path_for_sha(&sha).is_file() {
                    guard.statuses.insert(
                        art.id.canonical_full(),
                        NodeExtensionStatus {
                            id: art.id.clone(),
                            version: art.version.to_string(),
                            sha256: sha,
                            state: NodeExtensionState::Downloading,
                            error: None,
                        },
                    );
                }
            }
        }

        for art in artifacts {
            let _ = self.ensure_artifact(art).await;
        }
    }

    /// Retains all pinned versions (active activations or desired cluster/node specs) plus at most
    /// `max_cached_versions` recent inactive versions per `CanonicalExtensionId`.
    pub fn gc_old_versions(&self) {
        let mut guard = self
            .inner
            .state
            .lock()
            .expect("extension_cache state poisoned");
        let mut pinned_shas: HashSet<String> = guard.desired_shas.clone();
        for (sha, count) in &guard.active_pin_counts {
            if *count > 0 {
                pinned_shas.insert(sha.clone());
            }
        }

        let mut grouped: BTreeMap<String, Vec<CachedExtensionVersion>> = BTreeMap::new();
        for entry in guard.entries.drain(..) {
            grouped
                .entry(entry.id.canonical_full())
                .or_default()
                .push(entry);
        }

        let mut kept_entries = Vec::new();
        let mut kept_shas: HashSet<String> = pinned_shas.clone();
        let max_inactive = self.inner.max_cached_versions.load(Ordering::Relaxed);

        for (_canon_id, mut list) in grouped {
            list.sort_by(|a, b| {
                b.version
                    .cmp(&a.version)
                    .then_with(|| b.installed_at.cmp(&a.installed_at))
            });
            let mut inactive_kept = 0usize;
            for entry in list {
                let is_pinned = pinned_shas.contains(&entry.sha256);
                if is_pinned {
                    kept_shas.insert(entry.sha256.clone());
                    kept_entries.push(entry);
                } else if inactive_kept < max_inactive {
                    inactive_kept += 1;
                    kept_shas.insert(entry.sha256.clone());
                    kept_entries.push(entry);
                }
            }
        }

        guard.entries = kept_entries;
        self.save_index_locked(&guard.entries);

        if let Ok(rd) = std::fs::read_dir(&self.inner.blobs_dir) {
            for entry in rd.flatten() {
                let p = entry.path();
                let Some(fname) = p.file_name().and_then(|s| s.to_str()) else {
                    continue;
                };
                if let Some(sha) = fname.strip_suffix(".wasm") {
                    if !kept_shas.contains(sha) {
                        let _ = std::fs::remove_file(&p);
                    }
                }
            }
        }
    }

    pub fn acquire_activation_pins(
        &self,
        _activation_id: &ActivationId,
        shas: Vec<String>,
    ) -> ActivationExtensionGuard {
        let unique: Vec<String> = shas
            .into_iter()
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        if !unique.is_empty() {
            let mut guard = self
                .inner
                .state
                .lock()
                .expect("extension_cache state poisoned");
            for sha in &unique {
                *guard.active_pin_counts.entry(sha.clone()).or_insert(0) += 1;
            }
        }
        ActivationExtensionGuard {
            inner: self.inner.clone(),
            shas: unique,
        }
    }

    /// Best-effort on-demand recovery for any missing desired blob referenced by an activation snapshot.
    pub async fn ensure_cached_shas(&self, shas: &[String]) {
        let mut missing_arts = Vec::new();
        {
            let guard = self
                .inner
                .state
                .lock()
                .expect("extension_cache state poisoned");
            for sha in shas {
                let norm = sha.trim().to_ascii_lowercase();
                if norm.is_empty() || self.blob_path_for_sha(&norm).is_file() {
                    continue;
                }
                if let Some(art) = guard.desired_artifacts.get(&norm) {
                    missing_arts.push(art.clone());
                }
            }
        }
        for art in missing_arts {
            let _ = self.ensure_artifact(&art).await;
        }
    }

    /// Resolves `DispatchActivation.effective_extensions` into concrete `ExtensionSpec` paths
    /// (downloading any missing remote blobs on demand and acquiring RAII GC pins for the activation).
    pub async fn resolve_effective_extensions(
        &self,
        specs: &[EffectiveExtensionSpec],
        activation_id: &ActivationId,
    ) -> Result<(Vec<ExtensionSpec>, ActivationExtensionGuard), String> {
        let mut out = Vec::with_capacity(specs.len());
        let mut pins = Vec::new();

        for eff in specs {
            if !eff.enabled {
                out.push(ExtensionSpec {
                    name: eff.id.display_name(),
                    path: String::new(),
                    version: match &eff.source {
                        ExtensionArtifactSource::Remote { version, .. } => version.to_string(),
                        ExtensionArtifactSource::LocalDev { .. } => "local-dev".to_string(),
                    },
                    sha256: match &eff.source {
                        ExtensionArtifactSource::Remote { sha256, .. } => sha256.clone(),
                        ExtensionArtifactSource::LocalDev { .. } => String::new(),
                    },
                    enabled: false,
                    config: eff.config.clone(),
                    allowed_dirs: eff.allowed_dirs.clone(),
                    filter_env: eff.filter_env.clone(),
                });
                continue;
            }

            match &eff.source {
                ExtensionArtifactSource::Remote {
                    version,
                    wasm_url,
                    mirrors,
                    sha256,
                } => {
                    let art = ResolvedExtensionArtifact {
                        id: eff.id.clone(),
                        kind: ExtensionKind::SessionWasm,
                        version: *version,
                        wasm_url: wasm_url.clone(),
                        mirrors: mirrors.clone(),
                        sha256: sha256.clone(),
                    };
                    let blob_path = self.ensure_artifact(&art).await?;
                    let norm_sha = sha256.trim().to_ascii_lowercase();
                    pins.push(norm_sha.clone());
                    out.push(ExtensionSpec {
                        name: eff.id.display_name(),
                        path: blob_path.to_string_lossy().into_owned(),
                        version: version.to_string(),
                        sha256: norm_sha,
                        enabled: true,
                        config: eff.config.clone(),
                        allowed_dirs: eff.allowed_dirs.clone(),
                        filter_env: eff.filter_env.clone(),
                    });
                }
                ExtensionArtifactSource::LocalDev { dir } => {
                    let wasm_path = resolve_local_dev_wasm(&eff.id, dir)?;
                    out.push(ExtensionSpec {
                        name: eff.id.display_name(),
                        path: wasm_path.to_string_lossy().into_owned(),
                        version: "local-dev".to_string(),
                        sha256: String::new(),
                        enabled: true,
                        config: eff.config.clone(),
                        allowed_dirs: eff.allowed_dirs.clone(),
                        filter_env: eff.filter_env.clone(),
                    });
                }
            }
        }

        let guard = self.acquire_activation_pins(activation_id, pins);
        Ok((out, guard))
    }

    /// Resolves a `NodeExtensionCall` extension identifier against the local cached blobs
    /// (supporting `"name"` -> `"default:name"` or `"repo:name"`).
    pub fn resolve_node_extension_wasm(&self, raw_ext: &str) -> Result<PathBuf, String> {
        let trimmed = raw_ext.trim();
        let id = CanonicalExtensionId::parse(trimmed).map_err(|e| e.to_string())?;
        let guard = self
            .inner
            .state
            .lock()
            .expect("extension_cache state poisoned");

        // Prefer currently Ready status
        if let Some(st) = guard.statuses.get(&id.canonical_full()) {
            if st.state == NodeExtensionState::Ready {
                let p = self.blob_path_for_sha(&st.sha256);
                if p.is_file() {
                    return Ok(p);
                }
            }
        }

        // Fallback to newest cached entry on disk
        let mut candidates: Vec<&CachedExtensionVersion> =
            guard.entries.iter().filter(|e| e.id == id).collect();
        candidates.sort_by(|a, b| {
            b.version
                .cmp(&a.version)
                .then_with(|| b.installed_at.cmp(&a.installed_at))
        });
        for entry in candidates {
            let p = self.blob_path_for_sha(&entry.sha256);
            if p.is_file() {
                return Ok(p);
            }
        }

        Err(format!(
            "extension '{}' is not cached on this node (extensions_dir='{}')",
            id,
            self.inner.extensions_dir.display()
        ))
    }
}

pub fn resolve_local_dev_wasm(id: &CanonicalExtensionId, dir: &Path) -> Result<PathBuf, String> {
    if !dir.exists() {
        return Err(format!(
            "local_dev extension '{}' directory '{}' does not exist",
            id,
            dir.display()
        ));
    }

    let manifest_path = dir.join("ragent-ext.toml");
    let mut custom_wasm: Option<String> = None;
    let mut pkg_name = id.name.clone();
    if manifest_path.is_file() {
        if let Ok(raw) = std::fs::read_to_string(&manifest_path) {
            if let Ok(manifest) = toml::from_str::<ExtensionManifest>(&raw) {
                pkg_name = manifest.package.name;
                custom_wasm = manifest.package.wasm_file;
            }
        }
    }

    let clean_name = pkg_name.replace('-', "_");
    let mut candidates = Vec::new();
    if let Some(ref custom) = custom_wasm {
        let p = Path::new(custom);
        candidates.push(if p.is_absolute() {
            p.to_path_buf()
        } else {
            dir.join(p)
        });
    }
    let std_file = format!("ragent_{clean_name}_extension.wasm");
    let short_file = format!("{clean_name}.wasm");
    for rel in [
        PathBuf::from(&std_file),
        PathBuf::from(&short_file),
        PathBuf::from("target/wasm32-wasip2/release").join(&std_file),
        PathBuf::from("target/wasm32-wasip2/release").join(&short_file),
        PathBuf::from("target/wasm32-wasip2/debug").join(&std_file),
        PathBuf::from("target/wasm32-wasip2/debug").join(&short_file),
    ] {
        candidates.push(dir.join(rel));
    }

    for c in &candidates {
        if c.is_file() {
            return Ok(c.clone());
        }
    }

    Err(format!(
        "local_dev extension '{}' compiled .wasm not found inside '{}' (checked ragent-ext.toml and target/wasm32-wasip2/{{release,debug}})",
        id,
        dir.display()
    ))
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    format!("{:x}", hasher.finalize())
}
