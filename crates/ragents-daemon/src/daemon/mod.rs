mod dispatch;
mod host;
mod sync;

use crate::config::{DaemonConfig, ExecutorMode, LocalModelConfig};
use crate::extension_cache::ExtensionCacheManager;
use crate::interceptors::{DaemonInterceptor, DaemonInterceptorChain};
use dispatch::{execute_node_extension_call, policy_layer_to_capability_grants};
use host::DaemonProcessSink;
use ragents_client::{
    connect_daemon_tunnel_with_token, ClientError, DaemonPushEvent, NodeRegistrationReply,
    RagentsClient,
};
use ragents_core::{
    ControlPluginRunner, CoreExecutor, InProcessExecutor, ModelBackend, OpenResponsesModelBackend,
    ProcessManager, SubprocessExecutor,
};
use ragents_protocol::*;
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::{
    atomic::{AtomicU32, Ordering},
    Arc, Mutex,
};
use std::time::Duration;
use sync::ExtensionSyncCoordinator;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

pub(super) struct ActiveActivationControl {
    pub(super) session_id: SessionId,
    pub(super) cancel: CancellationToken,
    pub(super) permission_waiters:
        Arc<Mutex<HashMap<PermissionRequestId, oneshot::Sender<PermissionResolutionSpec>>>>,
}

#[derive(Clone)]
pub struct AgentDaemon {
    pub(super) config: Arc<DaemonConfig>,
    pub(super) discovered_models: Arc<Mutex<BTreeMap<String, LocalModelConfig>>>,
    pub(super) executor: Arc<dyn CoreExecutor>,
    pub(super) model_backend: Arc<dyn ModelBackend>,
    pub(super) interceptor_chain: DaemonInterceptorChain,
    pub(super) control_runner: ControlPluginRunner,
    pub(super) extension_cache: ExtensionCacheManager,
    extension_sync: ExtensionSyncCoordinator,
    /// Session-scoped permission grants (`AllowSession`)
    pub(super) session_grants: Arc<Mutex<HashMap<SessionId, Vec<CapabilityRequest>>>>,
    /// Workspace-scoped permission grants (`AllowWorkspace`, keyed by canonicalized `workspace_root`)
    pub(crate) workspace_grants: Arc<Mutex<HashMap<PathBuf, Vec<CapabilityRequest>>>>,
    /// Node/Daemon-scoped permission grants (`AllowNode`)
    pub(super) node_grants: Arc<Mutex<Vec<CapabilityRequest>>>,
}

impl AgentDaemon {
    pub fn new(config: DaemonConfig) -> Self {
        let executor: Arc<dyn CoreExecutor> = match config.executor_mode {
            ExecutorMode::Subprocess => Arc::new(SubprocessExecutor::new()),
            ExecutorMode::InProcess => Arc::new(InProcessExecutor),
        };
        let extension_cache = ExtensionCacheManager::new(
            config.extensions_dir.clone(),
            config.max_cached_extension_versions,
        );
        Self {
            config: Arc::new(config),
            discovered_models: Arc::new(Mutex::new(BTreeMap::new())),
            executor,
            model_backend: Arc::new(OpenResponsesModelBackend),
            interceptor_chain: DaemonInterceptorChain::default(),
            control_runner: ControlPluginRunner::new(),
            extension_cache,
            extension_sync: ExtensionSyncCoordinator::default(),
            session_grants: Arc::new(Mutex::new(HashMap::new())),
            workspace_grants: Arc::new(Mutex::new(HashMap::new())),
            node_grants: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn extension_cache(&self) -> &ExtensionCacheManager {
        &self.extension_cache
    }

    pub fn control_runner(&self) -> &ControlPluginRunner {
        &self.control_runner
    }

    pub fn with_executor(mut self, executor: Arc<dyn CoreExecutor>) -> Self {
        self.executor = executor;
        self
    }

    pub fn with_model_backend(mut self, model_backend: Arc<dyn ModelBackend>) -> Self {
        self.model_backend = model_backend;
        self
    }

    pub fn with_interceptor(mut self, interceptor: Arc<dyn DaemonInterceptor>) -> Self {
        self.interceptor_chain.push(interceptor);
        self
    }

    pub fn config(&self) -> &DaemonConfig {
        &self.config
    }

    pub fn effective_supported_models(&self) -> Vec<String> {
        let disc = self
            .discovered_models
            .lock()
            .expect("discovered_models mutex poisoned");
        self.config.supported_models_with_discovered(&disc)
    }

    pub fn effective_default_model(&self) -> Option<String> {
        self.config
            .default_model
            .clone()
            .or_else(|| self.effective_supported_models().into_iter().next())
    }

    pub fn sync_grants_from_node_spec(&self, node_spec: &NodeSpec) {
        {
            let mut n_guard = self.node_grants.lock().expect("node_grants mutex poisoned");
            n_guard.clear();
            for cap in policy_layer_to_capability_grants(&node_spec.effective_permissions()) {
                if !n_guard.contains(&cap) {
                    n_guard.push(cap);
                }
            }
        }
        {
            let mut w_guard = self
                .workspace_grants
                .lock()
                .expect("workspace_grants mutex poisoned");
            w_guard.clear();
            for (ws_str, pol) in &node_spec.workspace_permissions {
                let raw_path = PathBuf::from(ws_str);
                let canon_path = raw_path.canonicalize().unwrap_or_else(|_| raw_path.clone());
                let grants = policy_layer_to_capability_grants(pol);
                for key in [raw_path, canon_path] {
                    let entry = w_guard.entry(key).or_default();
                    for cap in &grants {
                        if !entry.contains(cap) {
                            entry.push(cap.clone());
                        }
                    }
                }
            }
        }
    }

    pub fn sync_session_grants(&self, session_id: &SessionId, policy: &PermissionPolicyLayer) {
        let grants = policy_layer_to_capability_grants(policy);
        let mut s_guard = self
            .session_grants
            .lock()
            .expect("session_grants mutex poisoned");
        if grants.is_empty() {
            s_guard.remove(session_id);
        } else {
            s_guard.insert(session_id.clone(), grants);
        }
    }

    /// Connects to `api-server`, registers the node, starts heartbeat and reconcile loop in the background.
    pub async fn start(&self, shutdown: CancellationToken) -> Result<(), ClientError> {
        if self.config.auto_discover_models {
            let discovered = self.config.discover_provider_models().await;
            if !discovered.is_empty() {
                *self
                    .discovered_models
                    .lock()
                    .expect("discovered_models mutex poisoned") = discovered;
            }
        }

        let client = RagentsClient::new(&self.config.server_url)
            .with_auth_token(self.config.auth_token.clone());
        let ws_url = client.ws_tunnel_url();
        let (tunnel, mut push_rx) =
            connect_daemon_tunnel_with_token(&ws_url, self.config.auth_token.as_deref()).await?;

        let hostname = std::env::var("HOSTNAME").unwrap_or_else(|_| "localhost".to_string());
        let os = std::env::consts::OS.to_string();
        let arch = std::env::consts::ARCH.to_string();

        let NodeRegistrationReply {
            lease_ttl_ms,
            node_spec: initial_node_spec,
            extension_revision,
            effective_interceptors,
            cluster_artifacts,
            ..
        } = tunnel
            .register_node_full(
                self.config.node_id.clone(),
                hostname,
                os,
                arch,
                self.config.labels.clone(),
                self.config.taints.clone(),
                self.effective_supported_models(),
                self.config.use_cluster_models,
                self.effective_default_model(),
                Some(self.config.default_system_prompt.clone()),
                self.config.default_permissions.clone(),
                self.extension_cache.statuses(),
                self.config.effective_allowed_workspace_dir_strings(),
                self.config.max_concurrent_runners,
                Some(Vec::new()),
            )
            .await?;
        self.sync_grants_from_node_spec(&initial_node_spec);
        self.extension_sync
            .apply_initial_sync(
                self,
                extension_revision,
                cluster_artifacts,
                effective_interceptors,
            )
            .await;
        self.extension_sync
            .spawn_worker(self.clone(), shutdown.clone());

        if self.config.parallel.enabled {
            let sup_cfg = (*self.config).clone();
            let sup_shutdown = shutdown.clone();
            if let Err(err) =
                crate::supervisor::ParallelSupervisor::start(sup_cfg, sup_shutdown).await
            {
                return Err(ClientError::Tunnel(format!(
                    "failed to start parallel supervisor: {err}"
                )));
            }
        }

        let active_runners = Arc::new(AtomicU32::new(0));
        let active_tasks: Arc<Mutex<HashMap<ActivationId, ActiveActivationControl>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let lease_epochs: Arc<Mutex<HashMap<ActivationId, LeaseEpoch>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let process_manager = Arc::new(ProcessManager::new(Some(Arc::new(DaemonProcessSink {
            tunnel: tunnel.clone(),
            lease_epochs: lease_epochs.clone(),
        }))));

        tunnel.set_auto_reconnect(true);

        let hb_tunnel = tunnel.clone();
        let hb_node_id = self.config.node_id.clone();
        let hb_runners = active_runners.clone();
        let hb_tasks = active_tasks.clone();
        let hb_cache = self.extension_cache.clone();
        let hb_shutdown = shutdown.clone();
        let hb_interval = Duration::from_millis((lease_ttl_ms / 3).max(500));
        let hb_timeout = Duration::from_millis(((lease_ttl_ms * 2) / 3).clamp(2_000, 30_000));
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(hb_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        if hb_tunnel.is_disconnected() {
                            continue;
                        }
                        let epoch = hb_tunnel.current_epoch();
                        let count = hb_runners.load(Ordering::Relaxed);
                        let statuses = hb_cache.statuses();
                        let hb_fut = {
                            let guard = hb_tasks.lock().expect("active_tasks mutex poisoned");
                            let running_ids: Vec<ActivationId> = guard.keys().cloned().collect();
                            hb_tunnel.start_heartbeat_with_extensions_timeout(
                                hb_node_id.clone(),
                                count,
                                Some(running_ids),
                                Some(statuses),
                                hb_timeout,
                            )
                        };
                        if let Err(err) = hb_fut.await {
                            eprintln!(
                                "[ragents-daemon] node '{}' heartbeat failed on epoch={}: {}; forcing disconnect",
                                hb_node_id, epoch, err
                            );
                            hb_tunnel.force_disconnect_if_epoch(epoch);
                        }
                    }
                    _ = hb_shutdown.cancelled() => break,
                }
            }
        });

        let daemon = self.clone();
        let ws_url_for_loop = ws_url.clone();
        tokio::spawn(async move {
            loop {
                let disconnected = tokio::select! {
                    maybe_push = push_rx.recv() => {
                        match maybe_push {
                            Some(DaemonPushEvent::DispatchActivation {
                                session,
                                activation,
                                lease_epoch,
                                cluster_system_prompt,
                                node_spec,
                                cluster_default_model,
                                cluster_model_provider,
                                effective_extensions,
                            }) => {
                                daemon.handle_dispatch(
                                    *session,
                                    *activation,
                                    lease_epoch,
                                    cluster_system_prompt,
                                    *node_spec,
                                    cluster_default_model,
                                    cluster_model_provider,
                                    effective_extensions,
                                    client.clone(),
                                    tunnel.clone(),
                                    active_runners.clone(),
                                    active_tasks.clone(),
                                    lease_epochs.clone(),
                                    process_manager.clone(),
                                    shutdown.clone(),
                                );
                                false
                            }
                            Some(DaemonPushEvent::SyncClusterExtensions {
                                revision,
                                artifacts,
                                effective_interceptors,
                            }) => {
                                let _ = daemon.extension_sync.enqueue_cluster_sync(
                                    revision,
                                    artifacts,
                                    effective_interceptors,
                                );
                                false
                            }
                            Some(DaemonPushEvent::ReconcileActivation {
                                activation_id,
                                desired_phase,
                                interaction_responses,
                                ..
                            }) => {
                                let maybe_ctrl = active_tasks
                                    .lock()
                                    .expect("active_tasks mutex poisoned")
                                    .get(&activation_id)
                                    .map(|c| (c.cancel.clone(), c.permission_waiters.clone()));

                                if let Some((cancel, waiters)) = maybe_ctrl {
                                    if desired_phase == DesiredActivationPhase::Cancelled {
                                        cancel.cancel();
                                    }
                                    for (req_id, res_spec) in interaction_responses {
                                        if let Some(tx) = waiters
                                            .lock()
                                            .expect("waiters mutex poisoned")
                                            .remove(&req_id)
                                        {
                                            let _ = tx.send(res_spec);
                                        }
                                    }
                                }
                                if desired_phase == DesiredActivationPhase::Cancelled {
                                    process_manager
                                        .cleanup_activation_processes(&activation_id)
                                        .await;
                                }
                                false
                            }
                            Some(DaemonPushEvent::CleanupSession { session_id }) => {
                                let cancels: Vec<CancellationToken> = active_tasks
                                    .lock()
                                    .expect("active_tasks mutex poisoned")
                                    .values()
                                    .filter(|c| c.session_id == session_id)
                                    .map(|c| c.cancel.clone())
                                    .collect();
                                for c in cancels {
                                    c.cancel();
                                }
                                process_manager.cleanup_session_processes(&session_id).await;
                                daemon
                                    .session_grants
                                    .lock()
                                    .expect("session_grants mutex poisoned")
                                    .remove(&session_id);
                                let _ = std::fs::remove_dir_all(
                                    daemon
                                        .config
                                        .temp_root_dir
                                        .join("sessions")
                                        .join(session_id.as_str()),
                                );
                                let _ = std::fs::remove_dir_all(
                                    daemon
                                        .config
                                        .temp_root_dir
                                        .join("floating")
                                        .join(session_id.as_str()),
                                );
                                false
                            }
                            Some(DaemonPushEvent::NodeExtensionCall {
                                request_id,
                                request,
                            }) => {
                                let cfg_for_ext = daemon.config.clone();
                                let cache_for_ext = daemon.extension_cache.clone();
                                let tunnel_for_ext = tunnel.clone();
                                tokio::spawn(async move {
                                    let resp = execute_node_extension_call(
                                        &cfg_for_ext,
                                        &cache_for_ext,
                                        request,
                                    )
                                    .await;
                                    tunnel_for_ext.send_node_extension_reply(request_id, resp);
                                });
                                false
                            }
                            Some(DaemonPushEvent::ListSessionProcesses {
                                request_id,
                                session_id,
                            }) => {
                                let processes = process_manager.list_session_processes(&session_id);
                                tunnel.send_list_session_processes_reply(
                                    request_id,
                                    ListSessionProcessesResponse {
                                        session_id,
                                        node_id: Some(daemon.config.node_id.clone()),
                                        node_online: true,
                                        processes,
                                        error: None,
                                    },
                                );
                                false
                            }
                            Some(DaemonPushEvent::StopSessionProcess {
                                request_id,
                                session_id,
                                process_id,
                            }) => {
                                let pm = process_manager.clone();
                                let tunnel_for_stop = tunnel.clone();
                                tokio::spawn(async move {
                                    let resp = match pm.stop_process(&session_id, &process_id).await
                                    {
                                        Ok(action_resp) => StopSessionProcessResponse {
                                            ok: action_resp.ok,
                                            process: action_resp.process,
                                            error: action_resp.error,
                                        },
                                        Err(e) => StopSessionProcessResponse {
                                            ok: false,
                                            process: None,
                                            error: Some(e.to_string()),
                                        },
                                    };
                                    tunnel_for_stop
                                        .send_stop_session_process_reply(request_id, resp);
                                });
                                false
                            }
                            Some(DaemonPushEvent::Disconnected) | None => true,
                        }
                    }
                    _ = shutdown.cancelled() => break,
                };

                if disconnected {
                    eprintln!(
                        "[ragents-daemon] node '{}' tunnel disconnected (epoch={}), starting reconnect loop",
                        daemon.config.node_id,
                        tunnel.current_epoch()
                    );
                    let mut backoff_ms = 100u64;
                    loop {
                        tokio::select! {
                            _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                            _ = shutdown.cancelled() => {
                                tunnel.set_auto_reconnect(false);
                                tunnel.force_disconnect();
                                return;
                            }
                        }
                        match connect_daemon_tunnel_with_token(
                            &ws_url_for_loop,
                            daemon.config.auth_token.as_deref(),
                        )
                        .await
                        {
                            Ok((new_tunnel, new_rx)) => {
                                let hostname = std::env::var("HOSTNAME")
                                    .unwrap_or_else(|_| "localhost".to_string());
                                let os = std::env::consts::OS.to_string();
                                let arch = std::env::consts::ARCH.to_string();
                                let running_ids: Vec<ActivationId> = active_tasks
                                    .lock()
                                    .expect("active_tasks mutex poisoned")
                                    .keys()
                                    .cloned()
                                    .collect();
                                match new_tunnel
                                    .register_node_full(
                                        daemon.config.node_id.clone(),
                                        hostname,
                                        os,
                                        arch,
                                        daemon.config.labels.clone(),
                                        daemon.config.taints.clone(),
                                        daemon.effective_supported_models(),
                                        daemon.config.use_cluster_models,
                                        daemon.effective_default_model(),
                                        Some(daemon.config.default_system_prompt.clone()),
                                        daemon.config.default_permissions.clone(),
                                        daemon.extension_cache.statuses(),
                                        daemon.config.effective_allowed_workspace_dir_strings(),
                                        daemon.config.max_concurrent_runners,
                                        Some(running_ids.clone()),
                                    )
                                    .await
                                {
                                    Ok(reply) => {
                                        daemon.sync_grants_from_node_spec(&reply.node_spec);
                                        let _ = daemon.extension_sync.enqueue_authoritative(
                                            reply.extension_revision,
                                            reply.cluster_artifacts,
                                            reply.effective_interceptors,
                                        );
                                        tunnel.replace_connection(&new_tunnel);
                                        push_rx = new_rx;
                                        eprintln!(
                                            "[ragents-daemon] node '{}' tunnel reconnected (new epoch={}, running_activations={})",
                                            daemon.config.node_id,
                                            tunnel.current_epoch(),
                                            running_ids.len()
                                        );
                                        break;
                                    }
                                    Err(err) => {
                                        eprintln!(
                                            "[ragents-daemon] node '{}' re-register failed during reconnect: {}",
                                            daemon.config.node_id, err
                                        );
                                        new_tunnel.force_disconnect();
                                    }
                                }
                            }
                            Err(err) => {
                                eprintln!(
                                    "[ragents-daemon] node '{}' reconnect dial failed: {}",
                                    daemon.config.node_id, err
                                );
                            }
                        }
                        backoff_ms = (backoff_ms * 2).min(2000);
                    }
                }
            }
            tunnel.set_auto_reconnect(false);
            tunnel.force_disconnect();
        });

        Ok(())
    }

    fn apply_resolved_interceptors(&self, resolved: &[ResolvedInterceptorSpec]) {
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
