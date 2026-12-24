mod host;

use crate::config::{DaemonConfig, ExecutorMode, LocalModelConfig};
use crate::extension_cache::ExtensionCacheManager;
use crate::interceptors::{DaemonInterceptor, DaemonInterceptorChain, InterceptedModelBackend};
use host::{DaemonCoreHost, DaemonProcessSink};
use ragents_client::{
    connect_daemon_tunnel_with_token, ClientError, DaemonPushEvent, DaemonTunnelHandle,
    NodeRegistrationReply, RagentsClient,
};
use ragents_core::{
    CoreError, CoreExecutor, CoreRunSpec, InProcessExecutor, ModelBackend,
    OpenResponsesModelBackend, ProcessManager, SandboxMode, SandboxState, SubprocessExecutor,
};
use ragents_protocol::*;
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::{
    atomic::{AtomicU32, Ordering},
    Arc, Mutex,
};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

struct ActiveActivationControl {
    session_id: SessionId,
    cancel: CancellationToken,
    permission_waiters:
        Arc<Mutex<HashMap<PermissionRequestId, oneshot::Sender<PermissionResolutionSpec>>>>,
}

#[derive(Clone)]
pub struct AgentDaemon {
    config: Arc<DaemonConfig>,
    discovered_models: Arc<Mutex<BTreeMap<String, LocalModelConfig>>>,
    executor: Arc<dyn CoreExecutor>,
    model_backend: Arc<dyn ModelBackend>,
    interceptor_chain: DaemonInterceptorChain,
    extension_cache: ExtensionCacheManager,
    /// Session-scoped permission grants (`AllowSession`)
    session_grants: Arc<Mutex<HashMap<SessionId, Vec<CapabilityRequest>>>>,
    /// Workspace-scoped permission grants (`AllowWorkspace`, keyed by canonicalized `workspace_root`)
    pub(crate) workspace_grants: Arc<Mutex<HashMap<PathBuf, Vec<CapabilityRequest>>>>,
    /// Node/Daemon-scoped permission grants (`AllowNode`)
    node_grants: Arc<Mutex<Vec<CapabilityRequest>>>,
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
            extension_cache,
            session_grants: Arc::new(Mutex::new(HashMap::new())),
            workspace_grants: Arc::new(Mutex::new(HashMap::new())),
            node_grants: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn extension_cache(&self) -> &ExtensionCacheManager {
        &self.extension_cache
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
        self.extension_cache
            .sync_artifacts(&cluster_artifacts)
            .await;
        self.apply_resolved_interceptors(&effective_interceptors);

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
                                revision: _,
                                artifacts,
                            }) => {
                                let cache = daemon.extension_cache.clone();
                                tokio::spawn(async move {
                                    cache.sync_artifacts(&artifacts).await;
                                });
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
                                        let daemon_sync = daemon.clone();
                                        let arts = reply.cluster_artifacts;
                                        let effective_ics = reply.effective_interceptors;
                                        tokio::spawn(async move {
                                            daemon_sync.extension_cache.sync_artifacts(&arts).await;
                                            daemon_sync.apply_resolved_interceptors(&effective_ics);
                                        });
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
            let driver = match &ic.driver {
                ClusterInterceptorDriver::Wasm {
                    sha256,
                    allowed_dirs,
                    ..
                } => {
                    let blob = self.extension_cache.blob_path_for_sha(sha256);
                    ExtensionDriverConfig::Wasm {
                        path: blob,
                        allowed_dirs: allowed_dirs.clone(),
                    }
                }
                ClusterInterceptorDriver::Webhook { endpoint } => ExtensionDriverConfig::Webhook {
                    endpoint: endpoint.clone(),
                },
            };
            specs.push(DaemonInterceptorSpec {
                id: ic.id.clone(),
                driver,
                hooks: ic.hooks.clone(),
                priority: ic.priority,
                timeout_ms: ic.timeout_ms,
                fail_policy: ic.fail_policy,
                config: ic.config.clone(),
            });
        }
        self.interceptor_chain.replace_configured(&specs);
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_dispatch(
        &self,
        session: Session,
        activation: Activation,
        lease_epoch: LeaseEpoch,
        cluster_system_prompt: String,
        node_spec: NodeSpec,
        cluster_default_model: Option<String>,
        cluster_model_provider: Option<ResolvedModelProvider>,
        effective_extensions_spec: Vec<EffectiveExtensionSpec>,
        http_client: RagentsClient,
        tunnel: DaemonTunnelHandle,
        active_runners: Arc<AtomicU32>,
        active_tasks: Arc<Mutex<HashMap<ActivationId, ActiveActivationControl>>>,
        lease_epochs: Arc<Mutex<HashMap<ActivationId, LeaseEpoch>>>,
        process_manager: Arc<ProcessManager>,
        daemon_shutdown: CancellationToken,
    ) {
        let daemon = self.clone();
        tokio::spawn(async move {
            let sess_id = SessionId::new(session.metadata.id.clone());
            let act_id = ActivationId::new(activation.metadata.id.clone());
            if active_tasks
                .lock()
                .expect("active_tasks mutex poisoned")
                .contains_key(&act_id)
            {
                eprintln!(
                    "[ragents-daemon] ignoring duplicate dispatch for already-active activation {} (session {})",
                    act_id, sess_id
                );
                return;
            }
            daemon.sync_grants_from_node_spec(&node_spec);
            daemon.sync_session_grants(&sess_id, &session.spec.permissions);

            let (resolved_extensions, _ext_pin_guard) = match daemon
                .extension_cache
                .resolve_effective_extensions(&effective_extensions_spec, &act_id)
                .await
            {
                Ok(pair) => pair,
                Err(err) => {
                    let _ = tunnel
                        .complete_activation(
                            sess_id,
                            act_id,
                            lease_epoch,
                            None,
                            ActivationTerminalOutcome::Failed { error: err },
                        )
                        .await;
                    return;
                }
            };

            let (effective_config, effective_permission, model_endpoint) = {
                let disc = daemon
                    .discovered_models
                    .lock()
                    .expect("discovered_models mutex poisoned")
                    .clone();
                let explicit_model = activation
                    .spec
                    .model_override
                    .as_ref()
                    .map(|m| m.name.clone())
                    .or_else(|| session.spec.model.as_ref().map(|m| m.name.clone()))
                    .or_else(|| daemon.config.default_model.clone());
                let is_local_model = explicit_model
                    .as_deref()
                    .map(|m| daemon.config.models.contains_key(m) || disc.contains_key(m))
                    .unwrap_or_else(|| {
                        cluster_default_model.is_none()
                            && (!daemon.config.models.is_empty() || !disc.is_empty())
                    });

                let resolved_provider = if daemon.config.use_cluster_models && !is_local_model {
                    let target_for_rpc = explicit_model
                        .clone()
                        .or_else(|| cluster_default_model.clone());
                    let matches_pushed = cluster_model_provider.as_ref().is_some_and(|p| {
                        target_for_rpc
                            .as_deref()
                            .map(|t| p.model_id == t)
                            .unwrap_or(true)
                    });
                    if matches_pushed {
                        cluster_model_provider.clone()
                    } else {
                        match tunnel.resolve_model_provider(target_for_rpc).await {
                            Ok(p) => Some(p),
                            Err(err) => {
                                let _ = tunnel
                                    .complete_activation(
                                        sess_id,
                                        act_id,
                                        lease_epoch,
                                        None,
                                        ActivationTerminalOutcome::Failed {
                                            error: err.to_string(),
                                        },
                                    )
                                    .await;
                                return;
                            }
                        }
                    }
                } else {
                    None
                };

                match daemon.config.merge_for_activation_with_cluster_context(
                    &disc,
                    &cluster_system_prompt,
                    &node_spec,
                    cluster_default_model.as_deref(),
                    resolved_provider.as_ref(),
                    resolved_extensions,
                    &session,
                    &activation,
                ) {
                    Ok(merged) => merged,
                    Err(err) => {
                        let _ = tunnel
                            .complete_activation(
                                sess_id,
                                act_id,
                                lease_epoch,
                                None,
                                ActivationTerminalOutcome::Failed {
                                    error: err.to_string(),
                                },
                            )
                            .await;
                        return;
                    }
                }
            };

            let session_tmp_dir = daemon
                .config
                .temp_root_dir
                .join("sessions")
                .join(sess_id.as_str());
            let extra_tmp_dirs = session.spec.extra_tmp_dirs.clone();
            let ancestor_tmp_dirs: Vec<PathBuf> = session
                .status
                .ancestor_session_ids
                .iter()
                .take(3)
                .map(|anc_sid| {
                    daemon
                        .config
                        .temp_root_dir
                        .join("sessions")
                        .join(anc_sid.as_str())
                })
                .filter(|p| p != &session_tmp_dir && !extra_tmp_dirs.contains(p) && p.is_dir())
                .collect();
            let workspace_root = match &session.spec.scheduling {
                SchedulingMode::Pinned { workspace_path, .. } => workspace_path.clone(),
                SchedulingMode::Floating { .. } => extra_tmp_dirs
                    .first()
                    .cloned()
                    .unwrap_or_else(|| session_tmp_dir.clone()),
            };
            let _ = std::fs::create_dir_all(&workspace_root);
            let _ = std::fs::create_dir_all(&session_tmp_dir);
            for extra_dir in &extra_tmp_dirs {
                let _ = std::fs::create_dir_all(extra_dir);
            }

            let task_cancel = daemon_shutdown.child_token();
            if activation.spec.desired_phase == DesiredActivationPhase::Cancelled {
                task_cancel.cancel();
            }

            let permission_waiters: Arc<
                Mutex<HashMap<PermissionRequestId, oneshot::Sender<PermissionResolutionSpec>>>,
            > = Arc::new(Mutex::new(HashMap::new()));

            {
                use std::collections::hash_map::Entry;
                let mut tasks_guard = active_tasks.lock().expect("active_tasks mutex poisoned");
                match tasks_guard.entry(act_id.clone()) {
                    Entry::Occupied(_) => {
                        eprintln!(
                            "[ragents-daemon] ignoring concurrent duplicate dispatch for activation {} (session {})",
                            act_id, sess_id
                        );
                        return;
                    }
                    Entry::Vacant(v) => {
                        v.insert(ActiveActivationControl {
                            session_id: sess_id.clone(),
                            cancel: task_cancel.clone(),
                            permission_waiters: permission_waiters.clone(),
                        });
                    }
                }
            }
            lease_epochs
                .lock()
                .expect("lease_epochs poisoned")
                .insert(act_id.clone(), lease_epoch);
            active_runners.fetch_add(1, Ordering::Relaxed);

            if let Err(err) = tunnel
                .accept_activation(
                    sess_id.clone(),
                    act_id.clone(),
                    lease_epoch,
                    effective_config.clone(),
                    effective_permission.clone(),
                )
                .await
            {
                eprintln!(
                    "[ragents-daemon] accept_activation failed for {} (session {}, epoch={}): {}",
                    act_id, sess_id, lease_epoch, err
                );
                active_runners.fetch_sub(1, Ordering::Relaxed);
                active_tasks
                    .lock()
                    .expect("active_tasks mutex poisoned")
                    .remove(&act_id);
                lease_epochs
                    .lock()
                    .expect("lease_epochs poisoned")
                    .remove(&act_id);
                return;
            }

            let norm_ws_key = workspace_root
                .canonicalize()
                .unwrap_or_else(|_| workspace_root.clone());

            let mut prior_grants = daemon
                .session_grants
                .lock()
                .expect("session_grants mutex poisoned")
                .get(&sess_id)
                .cloned()
                .unwrap_or_default();
            if let Some(ws_list) = daemon
                .workspace_grants
                .lock()
                .expect("workspace_grants mutex poisoned")
                .get(&norm_ws_key)
            {
                prior_grants.extend(ws_list.iter().cloned());
            }
            prior_grants.extend(
                daemon
                    .node_grants
                    .lock()
                    .expect("node_grants mutex poisoned")
                    .iter()
                    .cloned(),
            );

            let mut runtime_permissions = effective_permission.effective_policy.clone();
            for g in &prior_grants {
                match g {
                    CapabilityRequest::FileWrite { path } => {
                        let s = path.to_string_lossy().to_string();
                        let allow = runtime_permissions
                            .file_write
                            .get_or_insert_with(Default::default)
                            .allow
                            .get_or_insert_with(Vec::new);
                        if !allow.contains(&s) {
                            allow.push(s);
                        }
                    }
                    CapabilityRequest::FileRead { path } => {
                        let s = path.to_string_lossy().to_string();
                        let allow = runtime_permissions
                            .file_read
                            .get_or_insert_with(Default::default)
                            .allow
                            .get_or_insert_with(Vec::new);
                        if !allow.contains(&s) {
                            allow.push(s);
                        }
                    }
                    CapabilityRequest::CommandWorkDir { work_dir } => {
                        let s = work_dir.to_string_lossy().to_string();
                        let allow = runtime_permissions
                            .command_work_dir
                            .get_or_insert_with(Default::default)
                            .allow
                            .get_or_insert_with(Vec::new);
                        if !allow.contains(&s) {
                            allow.push(s);
                        }
                    }
                    CapabilityRequest::Http { .. } => {}
                }
            }
            runtime_permissions.prune_redundant();

            let sandbox_state = Arc::new(SandboxState::from_policy_with_tmp_dirs(
                SandboxMode::Auto,
                &workspace_root,
                &session_tmp_dir,
                &extra_tmp_dirs,
                &ancestor_tmp_dirs,
                &runtime_permissions,
            ));

            let mut policy_tmp_dirs = extra_tmp_dirs.clone();
            policy_tmp_dirs.extend(ancestor_tmp_dirs.iter().cloned());

            let host = Arc::new(DaemonCoreHost {
                node_id: daemon.config.node_id.clone(),
                session_id: sess_id.clone(),
                activation_id: act_id.clone(),
                lease_epoch,
                workspace_root: workspace_root.clone(),
                norm_workspace_key: norm_ws_key,
                session_tmp_dir: session_tmp_dir.clone(),
                extra_tmp_dirs: policy_tmp_dirs,
                effective_config: effective_config.clone(),
                effective_permission: effective_permission.clone(),
                effective_policy: runtime_permissions.clone(),
                interceptor_chain: daemon.interceptor_chain.clone(),
                activation_grants: Arc::new(Mutex::new(Vec::new())),
                session_grants: daemon.session_grants.clone(),
                workspace_grants: daemon.workspace_grants.clone(),
                node_grants: daemon.node_grants.clone(),
                sandbox_state,
                process_manager: process_manager.clone(),
                http_client,
                tunnel: tunnel.clone(),
                permission_waiters,
                permission_ask_lock: Arc::new(tokio::sync::Mutex::new(())),
                cancellation: task_cancel.clone(),
            });

            let run_spec = CoreRunSpec {
                session_id: sess_id.clone(),
                activation_id: act_id.clone(),
                workspace_root,
                session_tmp_dir,
                extra_tmp_dirs,
                ancestor_tmp_dirs,
                effective_config,
                effective_permissions: runtime_permissions,
                tool_policy: activation.spec.tool_policy.clone(),
                model_endpoint,
                max_turns: daemon.config.max_turns,
                max_tool_calls_per_turn: daemon.config.effective_max_tool_calls_per_turn(),
            };

            let effective_model_backend: Arc<dyn ModelBackend> =
                if daemon.interceptor_chain.is_empty() {
                    daemon.model_backend.clone()
                } else {
                    Arc::new(InterceptedModelBackend {
                        node_id: daemon.config.node_id.clone(),
                        session_id: sess_id.clone(),
                        activation_id: act_id.clone(),
                        session_labels: session.metadata.labels.clone(),
                        chain: daemon.interceptor_chain.clone(),
                        inner: daemon.model_backend.clone(),
                    })
                };

            let exec_res = daemon
                .executor
                .execute(run_spec, host, effective_model_backend, task_cancel)
                .await;

            process_manager.cleanup_activation_processes(&act_id).await;

            match exec_res {
                Ok(summary) => {
                    if summary.compacted_into_session_id.is_none() {
                        if let Err(err) = tunnel
                            .complete_activation(
                                sess_id.clone(),
                                act_id.clone(),
                                lease_epoch,
                                summary.last_turn_id,
                                ActivationTerminalOutcome::Succeeded {
                                    usage: summary.total_usage,
                                },
                            )
                            .await
                        {
                            eprintln!(
                                "[ragents-daemon] complete_activation(Succeeded) failed for {} (session {}, epoch={}): {}",
                                act_id, sess_id, lease_epoch, err
                            );
                        }
                    }
                }
                Err(CoreError::Cancelled) => {
                    if let Err(err) = tunnel
                        .complete_activation(
                            sess_id.clone(),
                            act_id.clone(),
                            lease_epoch,
                            None,
                            ActivationTerminalOutcome::Cancelled,
                        )
                        .await
                    {
                        eprintln!(
                            "[ragents-daemon] complete_activation(Cancelled) failed for {} (session {}, epoch={}): {}",
                            act_id, sess_id, lease_epoch, err
                        );
                    }
                }
                Err(err) => {
                    if let Err(comp_err) = tunnel
                        .complete_activation(
                            sess_id.clone(),
                            act_id.clone(),
                            lease_epoch,
                            None,
                            ActivationTerminalOutcome::Failed {
                                error: err.to_string(),
                            },
                        )
                        .await
                    {
                        eprintln!(
                            "[ragents-daemon] complete_activation(Failed) failed for {} (session {}, epoch={}): {}",
                            act_id, sess_id, lease_epoch, comp_err
                        );
                    }
                }
            }

            active_runners.fetch_sub(1, Ordering::Relaxed);
            active_tasks
                .lock()
                .expect("active_tasks mutex poisoned")
                .remove(&act_id);
            lease_epochs
                .lock()
                .expect("lease_epochs poisoned")
                .remove(&act_id);
        });
    }
}

fn policy_layer_to_capability_grants(policy: &PermissionPolicyLayer) -> Vec<CapabilityRequest> {
    let mut grants = Vec::new();
    if let Some(ref fr) = policy.file_read {
        if let Some(ref allows) = fr.allow {
            for pat in allows {
                if pat != "." && pat != "*" {
                    grants.push(CapabilityRequest::FileRead {
                        path: PathBuf::from(pat),
                    });
                }
            }
        }
    }
    if let Some(ref fw) = policy.file_write {
        if let Some(ref allows) = fw.allow {
            for pat in allows {
                if pat != "." && pat != "*" {
                    grants.push(CapabilityRequest::FileWrite {
                        path: PathBuf::from(pat),
                    });
                }
            }
        }
    }
    if let Some(ref cwd) = policy.command_work_dir {
        if let Some(ref allows) = cwd.allow {
            for pat in allows {
                if pat != "." && pat != "*" {
                    grants.push(CapabilityRequest::CommandWorkDir {
                        work_dir: PathBuf::from(pat),
                    });
                }
            }
        }
    }
    if let Some(ref hh) = policy.http_hosts {
        if let Some(ref allows) = hh.allow {
            for pat in allows {
                if pat != "*" {
                    grants.push(CapabilityRequest::Http {
                        scheme: "https".to_string(),
                        host: pat.clone(),
                        port: None,
                        method: "GET".to_string(),
                    });
                }
            }
        }
    }
    grants
}

async fn execute_node_extension_call(
    config: &DaemonConfig,
    cache: &ExtensionCacheManager,
    req: NodeExtensionCallRequest,
) -> NodeExtensionCallResponse {
    let raw_ext = req.extension.trim();
    if raw_ext.is_empty() {
        return NodeExtensionCallResponse {
            ok: false,
            error: Some("extension name cannot be empty".to_string()),
            ..Default::default()
        };
    }

    let wasm_path = match cache.resolve_node_extension_wasm(raw_ext) {
        Ok(p) => p,
        Err(e) => {
            return NodeExtensionCallResponse {
                ok: false,
                error: Some(e),
                ..Default::default()
            };
        }
    };
    if !wasm_path.is_file() {
        return NodeExtensionCallResponse {
            ok: false,
            error: Some(format!(
                "extension wasm not found at '{}'",
                wasm_path.display()
            )),
            ..Default::default()
        };
    }

    let _ = std::fs::create_dir_all(&config.temp_root_dir);
    let mut preopen_dirs: Vec<PathBuf> = config.effective_allowed_workspace_dirs();
    if !preopen_dirs.contains(&config.temp_root_dir) {
        preopen_dirs.push(config.temp_root_dir.clone());
    }
    let sys_tmp = std::env::temp_dir();
    if !preopen_dirs.contains(&sys_tmp) {
        preopen_dirs.push(sys_tmp);
    }

    if let Some(arr) = req.config.get("preopen_dirs").and_then(|v| v.as_array()) {
        for item in arr {
            if let Some(dir_str) = item.as_str() {
                let p = PathBuf::from(dir_str);
                if let Some(create_flag) = req.config.get("create_preopen_dirs") {
                    if create_flag.as_bool().unwrap_or(false) {
                        let _ = std::fs::create_dir_all(&p);
                    }
                }
                if config.validate_workspace_path(&p).is_ok() && !preopen_dirs.contains(&p) {
                    preopen_dirs.push(p);
                }
            }
        }
    }

    let primary_root = req
        .config
        .get("primary_root")
        .and_then(|v| v.as_str())
        .map(PathBuf::from)
        .filter(|p| config.validate_workspace_path(p).is_ok())
        .or_else(|| preopen_dirs.first().cloned())
        .unwrap_or_else(|| config.temp_root_dir.clone());

    let plugin = match ragents_core::WasmPlugin::load_from_file_with_workspace(
        raw_ext,
        &wasm_path,
        &primary_root,
        &preopen_dirs,
    )
    .await
    {
        Ok(p) => p,
        Err(e) => {
            return NodeExtensionCallResponse {
                ok: false,
                error: Some(format!("failed to instantiate extension: {e}")),
                ..Default::default()
            };
        }
    };

    let mut init_cfg = match req.config {
        serde_json::Value::Object(map) => map,
        _ => serde_json::Map::new(),
    };
    init_cfg.insert(
        "node_allowed_workspace_dirs".to_string(),
        serde_json::to_value(config.effective_allowed_workspace_dir_strings()).unwrap_or_default(),
    );
    init_cfg.insert(
        "node_temp_root_dir".to_string(),
        serde_json::Value::String(config.temp_root_dir.to_string_lossy().to_string()),
    );

    if let Err(e) = plugin
        .initialize(&serde_json::Value::Object(init_cfg))
        .await
    {
        return NodeExtensionCallResponse {
            ok: false,
            error: Some(format!("extension initialize failed: {e}")),
            ..Default::default()
        };
    }

    let hook_req = ragents_core::hooks::HookRequest {
        hook: "node.call".to_string(),
        protocol_version: 1,
        invocation_id: 1,
        iteration: None,
        payload: req.payload,
    };

    let invoke_res = plugin.invoke(&hook_req).await;
    let _ = plugin.shutdown().await;

    match invoke_res {
        Ok(val) => {
            if val.get("action").and_then(|a| a.as_str()) == Some("reject") {
                let reason = val
                    .get("reason")
                    .and_then(|r| r.as_str())
                    .unwrap_or("extension rejected request")
                    .to_string();
                return NodeExtensionCallResponse {
                    ok: false,
                    error: Some(reason),
                    ..Default::default()
                };
            }
            let output = val.get("payload").cloned().unwrap_or(val);
            NodeExtensionCallResponse {
                ok: true,
                error: None,
                output,
            }
        }
        Err(e) => NodeExtensionCallResponse {
            ok: false,
            error: Some(e.to_string()),
            ..Default::default()
        },
    }
}
