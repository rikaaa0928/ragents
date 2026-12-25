use super::AgentDaemon;
use ragents_protocol::*;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{watch, Notify};
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
struct SyncPayload {
    seq: u64,
    revision: u64,
    artifacts: Vec<ResolvedExtensionArtifact>,
    effective_interceptors: Vec<ResolvedInterceptorSpec>,
}

#[derive(Default)]
struct SyncQueueState {
    max_cluster_revision: u64,
    enqueued_seq: u64,
    pending: Option<SyncPayload>,
}

struct WorkerFlagGuard(Arc<AtomicBool>);

impl Drop for WorkerFlagGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

/// Coalescing, ordered background sync coordinator for cluster/node artifacts and interceptors.
/// Ensures:
/// 1) Stale out-of-order `SyncClusterExtensions` revisions never overwrite newer state.
/// 2) Artifact download + Wasmtime Component prewarming complete before switching the node's
///    `DaemonInterceptorChain` snapshot.
/// 3) Newly dispatched activations wait only for any in-flight sync already enqueued before them.
#[derive(Clone)]
pub(super) struct ExtensionSyncCoordinator {
    state: Arc<Mutex<SyncQueueState>>,
    notify_worker: Arc<Notify>,
    applied_tx: Arc<watch::Sender<u64>>,
    applied_rx: watch::Receiver<u64>,
    worker_started: Arc<AtomicBool>,
}

impl Default for ExtensionSyncCoordinator {
    fn default() -> Self {
        let (applied_tx, applied_rx) = watch::channel(0u64);
        Self {
            state: Arc::new(Mutex::new(SyncQueueState::default())),
            notify_worker: Arc::new(Notify::new()),
            applied_tx: Arc::new(applied_tx),
            applied_rx,
            worker_started: Arc::new(AtomicBool::new(false)),
        }
    }
}

impl ExtensionSyncCoordinator {
    pub(super) async fn apply_initial_sync(
        &self,
        daemon: &AgentDaemon,
        revision: u64,
        artifacts: Vec<ResolvedExtensionArtifact>,
        effective_interceptors: Vec<ResolvedInterceptorSpec>,
    ) {
        let seq = {
            let mut guard = self.state.lock().expect("extension_sync state poisoned");
            guard.max_cluster_revision = revision;
            guard.enqueued_seq += 1;
            guard.pending = None;
            guard.enqueued_seq
        };
        let payload = SyncPayload {
            seq,
            revision,
            artifacts,
            effective_interceptors,
        };
        apply_sync_payload(daemon, &payload).await;
        let _ = self.applied_tx.send(seq);
    }

    pub(super) fn spawn_worker(&self, daemon: AgentDaemon, shutdown: CancellationToken) {
        if self.worker_started.swap(true, Ordering::SeqCst) {
            return;
        }
        let coord = self.clone();
        tokio::spawn(async move {
            let _reset_guard = WorkerFlagGuard(coord.worker_started.clone());
            loop {
                if shutdown.is_cancelled() {
                    return;
                }
                let notified = coord.notify_worker.notified();
                let next = {
                    let mut guard = coord.state.lock().expect("extension_sync state poisoned");
                    guard.pending.take()
                };
                if let Some(payload) = next {
                    apply_sync_payload(&daemon, &payload).await;
                    let _ = coord.applied_tx.send(payload.seq);
                    continue;
                }
                tokio::select! {
                    _ = shutdown.cancelled() => {
                        coord.worker_started.store(false, Ordering::SeqCst);
                        return;
                    }
                    _ = notified => {}
                }
            }
        });
    }

    pub(super) fn enqueue_authoritative(
        &self,
        revision: u64,
        artifacts: Vec<ResolvedExtensionArtifact>,
        effective_interceptors: Vec<ResolvedInterceptorSpec>,
    ) -> u64 {
        let seq = {
            let mut guard = self.state.lock().expect("extension_sync state poisoned");
            guard.max_cluster_revision = revision;
            guard.enqueued_seq += 1;
            let seq = guard.enqueued_seq;
            guard.pending = Some(SyncPayload {
                seq,
                revision,
                artifacts,
                effective_interceptors,
            });
            seq
        };
        self.notify_worker.notify_one();
        seq
    }

    pub(super) fn enqueue_cluster_sync(
        &self,
        revision: u64,
        artifacts: Vec<ResolvedExtensionArtifact>,
        effective_interceptors: Vec<ResolvedInterceptorSpec>,
    ) -> Option<u64> {
        let seq = {
            let mut guard = self.state.lock().expect("extension_sync state poisoned");
            if revision > 0 && revision < guard.max_cluster_revision {
                return None;
            }
            guard.max_cluster_revision = guard.max_cluster_revision.max(revision);
            guard.enqueued_seq += 1;
            let seq = guard.enqueued_seq;
            guard.pending = Some(SyncPayload {
                seq,
                revision,
                artifacts,
                effective_interceptors,
            });
            seq
        };
        self.notify_worker.notify_one();
        Some(seq)
    }

    pub(super) fn current_enqueued_seq(&self) -> u64 {
        self.state
            .lock()
            .expect("extension_sync state poisoned")
            .enqueued_seq
    }

    pub(super) async fn wait_for_seq(&self, target_seq: u64, cancel: &CancellationToken) {
        if target_seq == 0 || !self.worker_started.load(Ordering::SeqCst) {
            return;
        }
        let mut rx = self.applied_rx.clone();
        if *rx.borrow() >= target_seq {
            return;
        }
        tokio::select! {
            _ = cancel.cancelled() => {}
            _ = rx.wait_for(|&applied| applied >= target_seq) => {}
        }
    }
}

async fn apply_sync_payload(daemon: &AgentDaemon, payload: &SyncPayload) {
    let _rev = payload.revision;
    daemon
        .extension_cache
        .sync_artifacts_without_gc(&payload.artifacts)
        .await;
    for ic in &payload.effective_interceptors {
        if let ClusterInterceptorDriver::Wasm { sha256, .. } = &ic.driver {
            let blob = daemon.extension_cache.blob_path_for_sha(sha256);
            if blob.is_file() {
                let _ = daemon
                    .control_runner
                    .prewarm_wasm(&blob, Some(sha256))
                    .await;
            }
        }
    }
    daemon.apply_resolved_interceptors(&payload.effective_interceptors);
    daemon.extension_cache.gc_old_versions();
}

impl AgentDaemon {
    pub(super) fn apply_resolved_interceptors(&self, resolved: &[ResolvedInterceptorSpec]) {
        let mut specs = Vec::with_capacity(resolved.len());
        for ic in resolved {
            let (driver, sha256) = match &ic.driver {
                ClusterInterceptorDriver::Wasm {
                    sha256,
                    allowed_dirs,
                    ..
                } => {
                    let blob = self.extension_cache.blob_path_for_sha(sha256);
                    (
                        ExtensionDriverConfig::Wasm {
                            path: blob,
                            allowed_dirs: allowed_dirs.clone(),
                        },
                        Some(sha256.clone()),
                    )
                }
                ClusterInterceptorDriver::Webhook { endpoint } => (
                    ExtensionDriverConfig::Webhook {
                        endpoint: endpoint.clone(),
                    },
                    None,
                ),
            };
            specs.push((
                DaemonInterceptorSpec {
                    id: ic.id.clone(),
                    driver,
                    hooks: ic.hooks.clone(),
                    priority: ic.priority,
                    timeout_ms: ic.timeout_ms,
                    fail_policy: ic.fail_policy,
                    config: ic.config.clone(),
                },
                sha256,
            ));
        }
        self.interceptor_chain
            .replace_configured_with_runner(&specs, &self.control_runner);
    }
}
