use crate::error::CoreError;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use wasmtime::component::Component;
use wasmtime::{Config, Engine};

pub(crate) const DEFAULT_COMPONENT_CACHE_CAPACITY: usize = 32;

static SHARED_ENGINE: OnceLock<Engine> = OnceLock::new();

pub(crate) fn global_engine() -> Result<&'static Engine, CoreError> {
    crate::ensure_rustls_crypto_provider();
    if let Some(engine) = SHARED_ENGINE.get() {
        return Ok(engine);
    }
    let config = Config::new();
    let engine = Engine::new(&config).map_err(|e| CoreError::ToolError(e.to_string()))?;
    let _ = SHARED_ENGINE.set(engine);
    SHARED_ENGINE
        .get()
        .ok_or_else(|| CoreError::ToolError("failed to initialize wasmtime engine".into()))
}

pub(crate) fn load_or_precompile_component(
    engine: &Engine,
    path: &Path,
) -> Result<Component, CoreError> {
    let wasm_bytes = std::fs::read(path).map_err(|e| {
        CoreError::ToolError(format!(
            "failed to read WebAssembly component from {path:?}: {e}"
        ))
    })?;
    compile_component_from_bytes(engine, path, &wasm_bytes)
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    format!("{:x}", hasher.finalize())
}

fn compile_component_from_bytes(
    engine: &Engine,
    path: &Path,
    wasm_bytes: &[u8],
) -> Result<Component, CoreError> {
    let mut disk_hasher = Sha256::new();
    disk_hasher.update(b"wasmtime-50-component-v2:");
    disk_hasher.update(std::env::consts::OS.as_bytes());
    disk_hasher.update(std::env::consts::ARCH.as_bytes());
    disk_hasher.update(wasm_bytes);
    let digest = format!("{:x}", disk_hasher.finalize());

    let cache_dir = std::env::temp_dir().join("ragents-cwasm-cache");
    let _ = std::fs::create_dir_all(&cache_dir);
    let cwasm_path = cache_dir.join(format!("{digest}.cwasm"));

    if cwasm_path.exists() {
        // SAFETY: The `.cwasm` file is keyed by SHA-256 of the source `.wasm` + OS/Arch + Wasmtime version
        // and produced exclusively by `Engine::precompile_component` on this host.
        if let Ok(component) = unsafe { Component::deserialize_file(engine, &cwasm_path) } {
            return Ok(component);
        }
    }

    if let Ok(precompiled) = engine.precompile_component(wasm_bytes) {
        let tmp_path = cache_dir.join(format!("{digest}.{}.tmp", std::process::id()));
        if std::fs::write(&tmp_path, &precompiled).is_ok() {
            let _ = std::fs::rename(&tmp_path, &cwasm_path);
        }
        if let Ok(component) = unsafe { Component::deserialize(engine, &precompiled) } {
            return Ok(component);
        }
    }

    Component::from_binary(engine, wasm_bytes).map_err(|error| {
        CoreError::ToolError(format!(
            "failed to compile WebAssembly component from {path:?}: {error}"
        ))
    })
}

#[derive(Default)]
struct LruInner {
    entries: HashMap<String, Component>,
    order: VecDeque<String>,
}

/// Bounded in-memory LRU cache of precompiled Wasmtime `Component` values keyed by lowercase `.wasm` SHA-256.
pub struct ComponentLruCache {
    capacity: usize,
    inner: Mutex<LruInner>,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl Default for ComponentLruCache {
    fn default() -> Self {
        Self::new(DEFAULT_COMPONENT_CACHE_CAPACITY)
    }
}

impl ComponentLruCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            inner: Mutex::new(LruInner::default()),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    pub fn get(&self, sha256: &str) -> Option<Component> {
        let key = sha256.trim().to_ascii_lowercase();
        let mut guard = self.inner.lock().expect("component cache poisoned");
        let comp = guard.entries.get(&key).cloned();
        if comp.is_some() {
            guard.order.retain(|k| k != &key);
            guard.order.push_back(key);
            self.hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.misses.fetch_add(1, Ordering::Relaxed);
        }
        comp
    }

    fn get_if_present(&self, sha256: &str) -> Option<Component> {
        let key = sha256.trim().to_ascii_lowercase();
        let mut guard = self.inner.lock().expect("component cache poisoned");
        let comp = guard.entries.get(&key).cloned();
        if comp.is_some() {
            guard.order.retain(|k| k != &key);
            guard.order.push_back(key);
            self.hits.fetch_add(1, Ordering::Relaxed);
        }
        comp
    }

    pub fn insert(&self, sha256: String, component: Component) {
        let key = sha256.trim().to_ascii_lowercase();
        let mut guard = self.inner.lock().expect("component cache poisoned");
        guard.entries.insert(key.clone(), component);
        guard.order.retain(|k| k != &key);
        guard.order.push_back(key);
        while guard.entries.len() > self.capacity {
            if let Some(evicted) = guard.order.pop_front() {
                guard.entries.remove(&evicted);
            } else {
                break;
            }
        }
    }

    pub fn contains_key(&self, sha256: &str) -> bool {
        let key = sha256.trim().to_ascii_lowercase();
        self.inner
            .lock()
            .expect("component cache poisoned")
            .entries
            .contains_key(&key)
    }

    pub fn stats(&self) -> (usize, u64, u64) {
        let len = self
            .inner
            .lock()
            .expect("component cache poisoned")
            .entries
            .len();
        (
            len,
            self.hits.load(Ordering::Relaxed),
            self.misses.load(Ordering::Relaxed),
        )
    }

    pub async fn get_or_load(
        self: &Arc<Self>,
        path: &Path,
        expected_sha256: Option<&str>,
    ) -> Result<Component, CoreError> {
        let norm_expected = expected_sha256
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty());

        if let Some(ref exp) = norm_expected {
            if let Some(comp) = self.get(exp) {
                return Ok(comp);
            }
        }

        let cache = Arc::clone(self);
        let path_owned = path.to_path_buf();
        tokio::task::spawn_blocking(move || {
            let engine = global_engine()?;
            let wasm_bytes = std::fs::read(&path_owned).map_err(|e| {
                CoreError::ToolError(format!(
                    "failed to read WebAssembly component from {path_owned:?}: {e}"
                ))
            })?;
            let actual_sha = sha256_hex(&wasm_bytes);

            if let Some(ref exp) = norm_expected {
                if &actual_sha != exp {
                    return Err(CoreError::ToolError(format!(
                        "WebAssembly component sha256 mismatch at {path_owned:?}: expected {exp}, got {actual_sha}"
                    )));
                }
                if let Some(cached) = cache.get_if_present(&actual_sha) {
                    return Ok(cached);
                }
            } else if let Some(cached) = cache.get(&actual_sha) {
                return Ok(cached);
            }

            let component = compile_component_from_bytes(engine, &path_owned, &wasm_bytes)?;
            cache.insert(actual_sha, component.clone());
            Ok(component)
        })
        .await
        .map_err(|e| CoreError::ToolError(format!("component compile task failed: {e}")))?
    }
}
