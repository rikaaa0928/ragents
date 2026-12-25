mod activation_rpc;
mod connect;
mod register_heartbeat;

pub use connect::{connect_daemon_tunnel, connect_daemon_tunnel_with_token};

use crate::ClientError;
use ragents_protocol::*;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, oneshot, Notify};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone)]
pub struct NodeRegistrationReply {
    pub lease_ttl_ms: u64,
    pub resource_version: ResourceVersion,
    pub node: Node,
    pub cluster_default_model: Option<String>,
    pub extension_revision: u64,
    pub effective_interceptors: Vec<ResolvedInterceptorSpec>,
    pub cluster_artifacts: Vec<ResolvedExtensionArtifact>,
}

#[derive(Debug, Clone)]
pub enum DaemonPushEvent {
    DispatchActivation {
        session: Box<Session>,
        activation: Box<Activation>,
        lease_epoch: LeaseEpoch,
        cluster_system_prompt: String,
        node: Box<Node>,
        cluster_default_model: Option<String>,
        cluster_model_provider: Option<ResolvedModelProvider>,
        effective_extensions: Vec<EffectiveExtensionSpec>,
    },
    SyncClusterExtensions {
        revision: u64,
        artifacts: Vec<ResolvedExtensionArtifact>,
        effective_interceptors: Vec<ResolvedInterceptorSpec>,
    },
    SyncNodeConfig {
        node: Box<Node>,
    },
    ReconcileActivation {
        session_id: SessionId,
        activation_id: ActivationId,
        lease_epoch: LeaseEpoch,
        desired_phase: DesiredActivationPhase,
        interaction_responses: BTreeMap<PermissionRequestId, PermissionResolutionSpec>,
    },
    CleanupSession {
        session_id: SessionId,
    },
    NodeExtensionCall {
        request_id: String,
        request: NodeExtensionCallRequest,
    },
    ListSessionProcesses {
        request_id: String,
        session_id: SessionId,
    },
    StopSessionProcess {
        request_id: String,
        session_id: SessionId,
        process_id: String,
    },
    Disconnected,
}

struct ActiveConnection {
    epoch: u64,
    out_tx: mpsc::UnboundedSender<DaemonToServerMessage>,
    pending: Arc<Mutex<HashMap<String, oneshot::Sender<ServerToDaemonMessage>>>>,
    push_tx: mpsc::UnboundedSender<DaemonPushEvent>,
    disconnected: Arc<AtomicBool>,
    cancel: CancellationToken,
}

#[derive(Clone)]
pub struct DaemonTunnelHandle {
    inner: Arc<Mutex<ActiveConnection>>,
    auto_reconnect: Arc<AtomicBool>,
    state_notify: Arc<Notify>,
}

type AckPayload = (
    Option<ResourceVersion>,
    Option<BatchSeq>,
    Option<SessionId>,
    DrainedRealtimeBatch,
);

type PendingReplyMap = Arc<Mutex<HashMap<String, oneshot::Sender<ServerToDaemonMessage>>>>;
type PreparedSingleCall = (
    String,
    PendingReplyMap,
    oneshot::Receiver<ServerToDaemonMessage>,
);

impl DaemonTunnelHandle {
    /// Enables or disables waiting for `replace_connection` when an in-flight RPC encounters
    /// a disconnect. Long-lived `AgentDaemon` loops enable this; one-shot clients leave it off.
    pub fn set_auto_reconnect(&self, enabled: bool) {
        self.auto_reconnect.store(enabled, Ordering::Release);
        self.state_notify.notify_waiters();
    }

    pub fn current_epoch(&self) -> u64 {
        self.inner.lock().expect("tunnel mutex poisoned").epoch
    }

    pub fn is_disconnected(&self) -> bool {
        self.inner
            .lock()
            .expect("tunnel mutex poisoned")
            .disconnected
            .load(Ordering::Acquire)
    }

    /// Atomically swaps the underlying WebSocket connection and pending map to a newly reconnected tunnel
    /// so all existing `DaemonTunnelHandle` clones (heartbeat, ProcessManager, active hosts) seamlessly
    /// use the new connection.
    pub fn replace_connection(&self, other: &DaemonTunnelHandle) {
        let new_conn = {
            let guard = other.inner.lock().expect("other tunnel mutex poisoned");
            ActiveConnection {
                epoch: 0,
                out_tx: guard.out_tx.clone(),
                pending: guard.pending.clone(),
                push_tx: guard.push_tx.clone(),
                disconnected: guard.disconnected.clone(),
                cancel: guard.cancel.clone(),
            }
        };
        let (old_pending, old_cancel, old_disc) = {
            let mut guard = self.inner.lock().expect("self tunnel mutex poisoned");
            let next_epoch = guard.epoch.wrapping_add(1);
            let old = std::mem::replace(
                &mut *guard,
                ActiveConnection {
                    epoch: next_epoch,
                    ..new_conn
                },
            );
            (old.pending, old.cancel, old.disconnected)
        };
        old_disc.store(true, Ordering::Release);
        old_cancel.cancel();
        old_pending
            .lock()
            .expect("old pending mutex poisoned")
            .clear();
        self.state_notify.notify_waiters();
    }

    /// Proactively clears pending RPC waiters, closes the underlying socket tasks, and notifies
    /// the daemon reconnect loop that the current WebSocket connection is unhealthy.
    pub fn force_disconnect(&self) {
        self.force_disconnect_internal(None);
    }

    /// Same as `force_disconnect`, but only triggers if the handle is still on `expected_epoch`
    /// so a stale heartbeat timeout from a previous socket cannot tear down a freshly reconnected one.
    pub fn force_disconnect_if_epoch(&self, expected_epoch: u64) -> bool {
        self.force_disconnect_internal(Some(expected_epoch))
    }

    fn force_disconnect_internal(&self, expected_epoch: Option<u64>) -> bool {
        let (pending, push_tx, cancel, disc) = {
            let guard = self.inner.lock().expect("tunnel mutex poisoned");
            if let Some(exp) = expected_epoch {
                if guard.epoch != exp {
                    return false;
                }
            }
            (
                guard.pending.clone(),
                guard.push_tx.clone(),
                guard.cancel.clone(),
                guard.disconnected.clone(),
            )
        };
        disc.store(true, Ordering::Release);
        cancel.cancel();
        pending.lock().expect("pending mutex poisoned").clear();
        let _ = push_tx.send(DaemonPushEvent::Disconnected);
        self.state_notify.notify_waiters();
        true
    }

    pub async fn call(
        &self,
        msg: DaemonToServerMessage,
    ) -> Result<ServerToDaemonMessage, ClientError> {
        self.call_with_timeout(msg, std::time::Duration::from_secs(120), 5)
            .await
    }

    pub async fn call_with_timeout(
        &self,
        msg: DaemonToServerMessage,
        timeout: std::time::Duration,
        max_attempts: usize,
    ) -> Result<ServerToDaemonMessage, ClientError> {
        self.call_with_timeout_internal(msg, timeout, max_attempts, true)
            .await
    }

    async fn call_with_timeout_internal(
        &self,
        msg: DaemonToServerMessage,
        timeout: std::time::Duration,
        max_attempts: usize,
        allow_reconnect_wait: bool,
    ) -> Result<ServerToDaemonMessage, ClientError> {
        let req_id = Self::extract_request_id(&msg).to_string();
        let max_attempts = max_attempts.max(1);
        let overall_deadline = tokio::time::Instant::now() + timeout;

        for attempt in 1..=max_attempts {
            let (out_tx, pending, conn_disc) = loop {
                let (is_disc, out_tx, pending, conn_disc) = {
                    let guard = self.inner.lock().expect("tunnel mutex poisoned");
                    (
                        guard.disconnected.load(Ordering::Acquire),
                        guard.out_tx.clone(),
                        guard.pending.clone(),
                        guard.disconnected.clone(),
                    )
                };
                if !is_disc {
                    break (out_tx, pending, conn_disc);
                }
                if !allow_reconnect_wait || !self.auto_reconnect.load(Ordering::Acquire) {
                    return Err(ClientError::Tunnel("tunnel disconnected".into()));
                }
                let remaining =
                    overall_deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    return Err(ClientError::Tunnel("tunnel call timed out".into()));
                }
                let notified = self.state_notify.notified();
                {
                    let guard = self.inner.lock().expect("tunnel mutex poisoned");
                    if !guard.disconnected.load(Ordering::Acquire)
                        || !self.auto_reconnect.load(Ordering::Acquire)
                    {
                        continue;
                    }
                }
                if tokio::time::timeout(remaining, notified).await.is_err() {
                    return Err(ClientError::Tunnel("tunnel call timed out".into()));
                }
            };

            let (tx, rx) = oneshot::channel();
            pending
                .lock()
                .expect("pending mutex poisoned")
                .insert(req_id.clone(), tx);

            if conn_disc.load(Ordering::Acquire) || out_tx.send(msg.clone()).is_err() {
                pending
                    .lock()
                    .expect("pending mutex poisoned")
                    .remove(&req_id);
                if attempt < max_attempts {
                    if !allow_reconnect_wait || !self.auto_reconnect.load(Ordering::Acquire) {
                        tokio::time::sleep(std::time::Duration::from_millis(300 * attempt as u64))
                            .await;
                    } else {
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    }
                    continue;
                }
                return Err(ClientError::Tunnel("tunnel write channel closed".into()));
            }

            let remaining = overall_deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                pending
                    .lock()
                    .expect("pending mutex poisoned")
                    .remove(&req_id);
                return Err(ClientError::Tunnel("tunnel call timed out".into()));
            }

            match tokio::time::timeout(remaining, rx).await {
                Ok(Ok(resp)) => return Ok(resp),
                Ok(Err(_)) => {
                    if attempt < max_attempts {
                        if !allow_reconnect_wait || !self.auto_reconnect.load(Ordering::Acquire) {
                            if conn_disc.load(Ordering::Acquire) {
                                return Err(ClientError::Tunnel(
                                    "tunnel response channel dropped".into(),
                                ));
                            }
                            tokio::time::sleep(std::time::Duration::from_millis(
                                300 * attempt as u64,
                            ))
                            .await;
                        } else {
                            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                        }
                        continue;
                    }
                    return Err(ClientError::Tunnel(
                        "tunnel response channel dropped".into(),
                    ));
                }
                Err(_) => {
                    pending
                        .lock()
                        .expect("pending mutex poisoned")
                        .remove(&req_id);
                    return Err(ClientError::Tunnel("tunnel call timed out".into()));
                }
            }
        }

        Err(ClientError::Tunnel("tunnel call failed".into()))
    }
}
