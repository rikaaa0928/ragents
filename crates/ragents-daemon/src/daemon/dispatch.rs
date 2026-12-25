use super::host::DaemonCoreHost;
use super::{ActiveActivationControl, AgentDaemon};
use crate::config::DaemonConfig;
use crate::extension_cache::ExtensionCacheManager;
use crate::interceptors::InterceptedModelBackend;
use ragents_client::{DaemonTunnelHandle, RagentsClient};
use ragents_core::{
    CoreError, CoreRunSpec, ModelBackend, ProcessManager, SandboxMode, SandboxState,
};
use ragents_protocol::*;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{
    atomic::{AtomicU32, Ordering},
    Arc, Mutex,
};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

impl AgentDaemon {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn handle_dispatch(
        &self,
        session: Session,
        activation: Activation,
        lease_epoch: LeaseEpoch,
        cluster_system_prompt: String,
        node: Node,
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
        let wait_sync_seq = daemon.extension_sync.current_enqueued_seq();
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
            daemon
                .extension_sync
                .wait_for_seq(wait_sync_seq, &daemon_shutdown)
                .await;
            if daemon_shutdown.is_cancelled() {
                return;
            }

            let (interceptor_snapshot, _interceptor_pin_guard) = daemon
                .interceptor_chain
                .current_snapshot_and_pin(&daemon.extension_cache, &act_id);
            daemon
                .extension_cache
                .ensure_cached_shas(interceptor_snapshot.wasm_sha256s())
                .await;

            daemon.apply_live_node(&node);
            daemon.sync_session_grants(&sess_id, &session.mut_spec.permissions);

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
                    .or_else(|| session.mut_spec.model.as_ref().map(|m| m.name.clone()))
                    .or_else(|| node.status.default_model.clone());
                let is_local_model = explicit_model
                    .as_deref()
                    .map(|m| daemon.config.models.contains_key(m) || disc.contains_key(m))
                    .unwrap_or_else(|| {
                        cluster_default_model.is_none()
                            && (!daemon.config.models.is_empty() || !disc.is_empty())
                    });

                let resolved_provider = if node.status.use_cluster_models && !is_local_model {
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
                    &node,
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
            let extra_tmp_dirs = session.mut_spec.extra_tmp_dirs.clone();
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
            if activation.mut_spec.desired_phase == DesiredActivationPhase::Cancelled {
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
                session_labels: session.metadata.labels.clone(),
                lease_epoch,
                workspace_root: workspace_root.clone(),
                norm_workspace_key: norm_ws_key,
                session_tmp_dir: session_tmp_dir.clone(),
                extra_tmp_dirs: policy_tmp_dirs,
                effective_config: effective_config.clone(),
                effective_permission: effective_permission.clone(),
                effective_policy: runtime_permissions.clone(),
                interceptor_chain: interceptor_snapshot.clone(),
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
                max_turns: node.status.max_turns,
                max_tool_calls_per_turn: (node.status.max_tool_calls_per_turn > 0)
                    .then_some(node.status.max_tool_calls_per_turn),
            };

            let effective_model_backend: Arc<dyn ModelBackend> = if interceptor_snapshot.is_empty()
            {
                daemon.model_backend.clone()
            } else {
                Arc::new(InterceptedModelBackend {
                    node_id: daemon.config.node_id.clone(),
                    session_id: sess_id.clone(),
                    activation_id: act_id.clone(),
                    session_labels: session.metadata.labels.clone(),
                    chain: interceptor_snapshot,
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

pub(super) fn policy_layer_to_capability_grants(
    policy: &PermissionPolicyLayer,
) -> Vec<CapabilityRequest> {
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

pub(super) async fn execute_node_extension_call(
    config: &DaemonConfig,
    live_node: Option<&Node>,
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
    let mut preopen_dirs: Vec<PathBuf> = match live_node {
        Some(n) => config.effective_allowed_workspace_dirs_for_node(n),
        None => config.effective_allowed_workspace_dirs(),
    };
    if !preopen_dirs.contains(&config.temp_root_dir) {
        preopen_dirs.push(config.temp_root_dir.clone());
    }
    let sys_tmp = std::env::temp_dir();
    if !preopen_dirs.contains(&sys_tmp) {
        preopen_dirs.push(sys_tmp);
    }
    let validate_ws = |p: &PathBuf| match live_node {
        Some(n) => config.validate_workspace_path_for_node(n, p).is_ok(),
        None => config.validate_workspace_path(p).is_ok(),
    };

    if let Some(arr) = req.config.get("preopen_dirs").and_then(|v| v.as_array()) {
        for item in arr {
            if let Some(dir_str) = item.as_str() {
                let p = PathBuf::from(dir_str);
                if let Some(create_flag) = req.config.get("create_preopen_dirs") {
                    if create_flag.as_bool().unwrap_or(false) {
                        let _ = std::fs::create_dir_all(&p);
                    }
                }
                if validate_ws(&p) && !preopen_dirs.contains(&p) {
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
        .filter(validate_ws)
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
    let allowed_dir_strings: Vec<String> = match live_node {
        Some(n) => config
            .effective_allowed_workspace_dirs_for_node(n)
            .into_iter()
            .map(|p| p.to_string_lossy().to_string())
            .collect(),
        None => config.effective_allowed_workspace_dir_strings(),
    };
    init_cfg.insert(
        "node_allowed_workspace_dirs".to_string(),
        serde_json::to_value(allowed_dir_strings).unwrap_or_default(),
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
