use super::*;

#[tokio::test]
async fn test_background_process_lifecycle_logs_stop_and_multi_block_realtime_queue() {
    let shell_wasm_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../extensions/shell/target/wasm32-wasip2/release/ragent_shell_extension.wasm");
    if !shell_wasm_path.exists() {
        return;
    }

    let store = SqliteStore::open_in_memory().unwrap();
    let state = ApiServerState::new(store, 5000);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server_cancel = CancellationToken::new();
    let addr = serve_tcp(listener, state, server_cancel.clone())
        .await
        .unwrap();
    let server_url = format!("http://{addr}");
    let client = RagentsClient::new(&server_url);

    let base_tmp =
        std::path::PathBuf::from("/tmp").join(format!("ragents-bg-proc-{}", uuid::Uuid::now_v7()));
    let ws_root = base_tmp.join("ws");
    std::fs::create_dir_all(&ws_root).unwrap();

    let mut cfg = DaemonConfig::default_local("node-bg", &server_url);
    cfg.temp_root_dir = base_tmp.join("tmp");
    cfg.extensions_dir = base_tmp.join("extensions");
    cfg.executor_mode = ExecutorMode::Subprocess;
    install_test_cluster_wasm(
        &client,
        "shell",
        &shell_wasm_path,
        serde_json::json!({}),
        vec![],
        vec![],
    )
    .await;

    struct BgTestBackend {
        step_counter: std::sync::atomic::AtomicUsize,
        session_id: Arc<Mutex<Option<SessionId>>>,
        client: RagentsClient,
        session_srv_proc_id: Arc<Mutex<Option<String>>>,
        act_srv_pid: Arc<Mutex<Option<u32>>>,
    }

    #[async_trait]
    impl ModelBackend for BgTestBackend {
        async fn create_response(
            &self,
            _endpoint: &ModelEndpointConfig,
            request: CreateResponseBody,
        ) -> Result<ResponseResource, CoreError> {
            let step = self
                .step_counter
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let items = match request.input {
                Some(openresponses_rust::Input::Items(ref v)) => v.clone(),
                _ => Vec::new(),
            };

            match step {
                0 => Ok(make_openresponses_resource(
                    "resp_bg_1",
                    "gpt-4.1",
                    vec![
                        Item::FunctionCall {
                            id: Some("fc_bg_short".into()),
                            call_id: "call_bg_short".into(),
                            name: "shell".into(),
                            arguments: serde_json::json!({
                                "command": "echo out_line_1 && echo err_line_1 >&2 && sleep 0.3 && echo out_line_2",
                                "wait": false,
                                "lifecycle": "activation"
                            })
                            .to_string(),
                            status: None,
                        },
                        Item::FunctionCall {
                            id: Some("fc_bg_act".into()),
                            call_id: "call_bg_act".into(),
                            name: "shell".into(),
                            arguments: serde_json::json!({
                                "command": "sleep 60",
                                "wait": false,
                                "lifecycle": "activation"
                            })
                            .to_string(),
                            status: None,
                        },
                        Item::FunctionCall {
                            id: Some("fc_bg_sess".into()),
                            call_id: "call_bg_sess".into(),
                            name: "shell".into(),
                            arguments: serde_json::json!({
                                "command": "echo session_daemon_ready && sleep 60",
                                "wait": false,
                                "lifecycle": "session"
                            })
                            .to_string(),
                            status: None,
                        },
                    ],
                    None,
                )),
                1 => {
                    let mut short_id = String::new();
                    for item in &items {
                        if let Item::FunctionCallOutput {
                            call_id, output, ..
                        } = item
                        {
                            let text = serde_json::to_value(output)
                                .ok()
                                .and_then(|v| v.as_str().map(String::from))
                                .unwrap_or_default();
                            if call_id == "call_bg_short" {
                                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) {
                                    short_id = v["process_id"]
                                        .as_str()
                                        .unwrap_or_default()
                                        .to_string();
                                }
                            } else if call_id == "call_bg_act" {
                                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) {
                                    *self.act_srv_pid.lock().unwrap() =
                                        v["pid"].as_u64().map(|p| p as u32);
                                }
                            } else if call_id == "call_bg_sess" {
                                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) {
                                    *self.session_srv_proc_id.lock().unwrap() =
                                        v["process_id"].as_str().map(String::from);
                                }
                            }
                        }
                    }

                    tokio::time::sleep(std::time::Duration::from_millis(450)).await;
                    let maybe_sess = self.session_id.lock().unwrap().clone();
                    if let Some(sess_id) = maybe_sess {
                        let _ = self
                            .client
                            .enqueue_session_message(
                                &sess_id,
                                QueueKind::Realtime,
                                EnqueueSessionMessageRequest::from_text(
                                    "User steer message block #1",
                                ),
                            )
                            .await;
                        let _ = self
                            .client
                            .enqueue_session_message(
                                &sess_id,
                                QueueKind::Realtime,
                                EnqueueSessionMessageRequest::from_text(
                                    "User steer message block #2",
                                ),
                            )
                            .await;
                    }

                    Ok(make_openresponses_resource(
                        "resp_bg_2",
                        "gpt-4.1",
                        vec![
                            Item::FunctionCall {
                                id: Some("fc_logs_out".into()),
                                call_id: "call_logs_out".into(),
                                name: "process_logs".into(),
                                arguments: serde_json::json!({
                                    "process_id": short_id,
                                    "stream": "stdout"
                                })
                                .to_string(),
                                status: None,
                            },
                            Item::FunctionCall {
                                id: Some("fc_logs_err".into()),
                                call_id: "call_logs_err".into(),
                                name: "process_logs".into(),
                                arguments: serde_json::json!({
                                    "process_id": short_id,
                                    "stream": "stderr"
                                })
                                .to_string(),
                                status: None,
                            },
                        ],
                        None,
                    ))
                }
                2 => Ok(make_openresponses_resource(
                    "resp_bg_3",
                    "gpt-4.1",
                    vec![Item::assistant_message("Activation 1 done.")],
                    None,
                )),
                3 => {
                    let sess_proc = self
                        .session_srv_proc_id
                        .lock()
                        .unwrap()
                        .clone()
                        .expect("session proc id");
                    Ok(make_openresponses_resource(
                        "resp_bg_4",
                        "gpt-4.1",
                        vec![
                            Item::FunctionCall {
                                id: Some("fc_st".into()),
                                call_id: "call_st".into(),
                                name: "process_status".into(),
                                arguments: serde_json::json!({
                                    "process_id": sess_proc
                                })
                                .to_string(),
                                status: None,
                            },
                            Item::FunctionCall {
                                id: Some("fc_stop".into()),
                                call_id: "call_stop".into(),
                                name: "process_stop".into(),
                                arguments: serde_json::json!({
                                    "process_id": sess_proc
                                })
                                .to_string(),
                                status: None,
                            },
                        ],
                        None,
                    ))
                }
                _ => Ok(make_openresponses_resource(
                    "resp_bg_5",
                    "gpt-4.1",
                    vec![Item::assistant_message("Activation 2 done.")],
                    None,
                )),
            }
        }
    }

    let session_id_holder = Arc::new(Mutex::new(None));
    let session_srv_proc_id = Arc::new(Mutex::new(None));
    let act_srv_pid = Arc::new(Mutex::new(None));

    let backend = Arc::new(BgTestBackend {
        step_counter: std::sync::atomic::AtomicUsize::new(0),
        session_id: session_id_holder.clone(),
        client: client.clone(),
        session_srv_proc_id: session_srv_proc_id.clone(),
        act_srv_pid: act_srv_pid.clone(),
    });

    let daemon = AgentDaemon::new(cfg).with_model_backend(backend);
    let d_cancel = CancellationToken::new();
    daemon.start(d_cancel.clone()).await.unwrap();

    let created = client
        .create_session(CreateSessionRequest {
            session_id: None,
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node-bg"),
                    workspace_path: ws_root.clone(),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: None,
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: None,
        })
        .await
        .unwrap();
    let sess_id = SessionId::new(created.session.metadata.id);
    *session_id_holder.lock().unwrap() = Some(sess_id.clone());

    let act1 = client
        .enqueue_session_message(
            &sess_id,
            QueueKind::Pending,
            EnqueueSessionMessageRequest::from_text("Start background services"),
        )
        .await
        .unwrap();
    let act1_id = act1.spawned_activation_id.unwrap();

    let mut watch = client.watch_events(Some(&sess_id), 0).await.unwrap();
    while let Some(Ok(env)) = watch.next().await {
        if env.activation_id.as_ref() == Some(&act1_id)
            && matches!(env.event, SessionEvent::ActivationCompleted { .. })
        {
            break;
        }
    }

    let ctx1 = client.get_session_context(&sess_id).await.unwrap();
    let multi_block_msg = ctx1.effective_items.iter().find(|item| {
        if let Item::Message { content, .. } = item {
            content.len() >= 2
        } else {
            false
        }
    });
    assert!(
        multi_block_msg.is_some(),
        "Expected drained real-time queue item to have multiple separate MessageContent blocks, got items: {:?}",
        ctx1.effective_items
    );
    if let Some(Item::Message { content, .. }) = multi_block_msg {
        let n = content.len();
        let second_last = serde_json::to_string(&content[n - 2]).unwrap();
        let last = serde_json::to_string(&content[n - 1]).unwrap();
        assert!(second_last.contains("User steer message block #1"));
        assert!(last.contains("User steer message block #2"));
    }
    let ctx1_json = serde_json::to_string(&ctx1.effective_items).unwrap();
    assert!(
        ctx1_json.contains("Background Process Exited"),
        "ctx1 must also contain background process exit notification: {ctx1_json}"
    );

    let maybe_act_pid = *act_srv_pid.lock().unwrap();
    if let Some(act_pid) = maybe_act_pid {
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        let status = std::process::Command::new("kill")
            .arg("-0")
            .arg(act_pid.to_string())
            .status();
        assert!(
            status.map(|s| !s.success()).unwrap_or(true),
            "activation-scoped background process pid {act_pid} should have been terminated"
        );
    }

    let act2 = client
        .enqueue_session_message(
            &sess_id,
            QueueKind::Pending,
            EnqueueSessionMessageRequest::from_text("Check and stop session process"),
        )
        .await
        .unwrap();
    let act2_id = act2.spawned_activation_id.unwrap();

    while let Some(Ok(env)) = watch.next().await {
        if env.activation_id.as_ref() == Some(&act2_id)
            && matches!(env.event, SessionEvent::ActivationCompleted { .. })
        {
            break;
        }
    }

    let ctx2 = client.get_session_context(&sess_id).await.unwrap();
    let ctx2_json = serde_json::to_string(&ctx2.effective_items).unwrap();
    assert!(
        ctx2_json.contains("\\\"phase\\\": \\\"running\\\""),
        "ctx2: {ctx2_json}"
    );
    assert!(
        ctx2_json.contains("\\\"phase\\\": \\\"killed\\\""),
        "ctx2: {ctx2_json}"
    );
    assert!(ctx2_json.contains("out_line_1"), "ctx2: {ctx2_json}");
    assert!(ctx2_json.contains("err_line_1"), "ctx2: {ctx2_json}");

    // Now that `sess_id` is completely idle (`act2` has completed), enqueue a realtime message
    // and verify that `enqueue_session_message(Realtime)` automatically spawns and runs a Continuation Activation!
    let wake_resp = client
        .enqueue_session_message(
            &sess_id,
            QueueKind::Realtime,
            EnqueueSessionMessageRequest::from_text("Wake up idle session via realtime queue!"),
        )
        .await
        .unwrap();
    let wake_act_id = wake_resp
        .spawned_activation_id
        .expect("enqueue_session_message(Realtime) on idle session must auto-spawn an activation");

    while let Some(Ok(env)) = watch.next().await {
        if env.activation_id.as_ref() == Some(&wake_act_id)
            && matches!(env.event, SessionEvent::ActivationCompleted { .. })
        {
            break;
        }
    }

    let ctx3 = client.get_session_context(&sess_id).await.unwrap();
    let ctx3_json = serde_json::to_string(&ctx3.effective_items).unwrap();
    assert!(
        ctx3_json.contains("Wake up idle session via realtime queue!"),
        "ctx3 must contain the drained realtime message that woke up the session: {ctx3_json}"
    );

    d_cancel.cancel();
    server_cancel.cancel();
    let _ = std::fs::remove_dir_all(&base_tmp);
}

#[tokio::test]
async fn test_daemon_auto_reconnect_and_session_close_process_cleanup() {
    use std::path::PathBuf;
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let shell_wasm = manifest_dir
        .join("../../extensions/shell/target/wasm32-wasip2/release/ragent_shell_extension.wasm");
    assert!(
        shell_wasm.exists(),
        "ragent_shell_extension.wasm must exist"
    );

    let base_tmp = PathBuf::from("/tmp").join(format!("ragents_reconn_{}", uuid::Uuid::now_v7()));
    let ws_dir = base_tmp.join("ws");
    let db_path = base_tmp.join("state.db");
    std::fs::create_dir_all(&ws_dir).unwrap();

    let store1 = SqliteStore::open(&db_path).unwrap();
    let state1 = ApiServerState::new(store1, 5000);
    let server_cancel_1 = CancellationToken::new();
    let listener1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = serve_tcp(listener1, state1, server_cancel_1.clone())
        .await
        .unwrap();
    let server_url = format!("http://{addr}");
    let client = RagentsClient::new(&server_url);

    struct ReconnectTestBackend {
        step: Mutex<usize>,
        captured_pid: Arc<Mutex<Option<u32>>>,
    }

    #[async_trait]
    impl ModelBackend for ReconnectTestBackend {
        async fn create_response(
            &self,
            _endpoint: &ModelEndpointConfig,
            request: CreateResponseBody,
        ) -> Result<ResponseResource, CoreError> {
            if let Some(openresponses_rust::Input::Items(items)) = &request.input {
                for it in items {
                    if let Item::FunctionCallOutput {
                        output: openresponses_rust::FunctionOutput::Text(t),
                        ..
                    } = it
                    {
                        if let Ok(v) = serde_json::from_str::<serde_json::Value>(t) {
                            if let Some(pid) = v.get("pid").and_then(|p| p.as_u64()) {
                                *self.captured_pid.lock().unwrap() = Some(pid as u32);
                            }
                        }
                    }
                }
            }

            let s = {
                let mut g = self.step.lock().unwrap();
                *g += 1;
                *g
            };

            let out = match s {
                1 => vec![Item::FunctionCall {
                    id: None,
                    call_id: "call_bg_srv".into(),
                    name: "shell".into(),
                    arguments: serde_json::json!({
                        "command": "sleep 60",
                        "wait": false,
                        "lifecycle": "session"
                    })
                    .to_string(),
                    status: None,
                }],
                2 => vec![Item::assistant_message(
                    "Session background process started.",
                )],
                _ => vec![Item::assistant_message(
                    "Executed activation after daemon auto-reconnected!",
                )],
            };

            Ok(make_openresponses_resource(
                &format!("resp_reconn_{s}"),
                "gpt-4.1",
                out,
                None,
            ))
        }
    }

    let captured_pid = Arc::new(Mutex::new(None));
    let mut cfg = DaemonConfig::default_local("node_reconn", &server_url);
    cfg.temp_root_dir = base_tmp.join("tmp");
    cfg.extensions_dir = base_tmp.join("extensions");
    install_test_cluster_wasm(
        &client,
        "shell",
        &shell_wasm,
        serde_json::json!({}),
        vec![],
        vec![],
    )
    .await;

    let daemon = AgentDaemon::new(cfg).with_model_backend(Arc::new(ReconnectTestBackend {
        step: Mutex::new(0),
        captured_pid: captured_pid.clone(),
    }));
    let d_cancel = CancellationToken::new();
    daemon.start(d_cancel.clone()).await.unwrap();

    let created = client
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_reconn_1")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_reconn"),
                    workspace_path: ws_dir.clone(),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: None,
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text(
                "Start session background sleep",
            )),
        })
        .await
        .unwrap();
    let sess_id = SessionId::new(created.session.metadata.id);
    let act1_id = created.spawned_activation_id.unwrap();

    let mut watch1 = client.watch_events(Some(&sess_id), 0).await.unwrap();
    while let Some(Ok(env)) = watch1.next().await {
        if env.activation_id.as_ref() == Some(&act1_id)
            && matches!(env.event, SessionEvent::ActivationCompleted { .. })
        {
            break;
        }
    }
    drop(watch1);

    let bg_pid = captured_pid
        .lock()
        .unwrap()
        .expect("captured session-scoped background process pid");
    let alive_before = std::process::Command::new("kill")
        .arg("-0")
        .arg(bg_pid.to_string())
        .status()
        .map(|s| s.success())
        .unwrap_or(false);
    assert!(
        alive_before,
        "session background process {bg_pid} must be alive"
    );

    // 1. Simulate `api-server` restart: shut down `server_cancel_1`, wait briefly, then bind `addr` again!
    server_cancel_1.cancel();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    let store2 = SqliteStore::open(&db_path).unwrap();
    let state2 = ApiServerState::new(store2, 5000);
    let server_cancel_2 = CancellationToken::new();
    let listener2 = TcpListener::bind(addr).await.unwrap();
    serve_tcp(listener2, state2, server_cancel_2.clone())
        .await
        .unwrap();

    // Wait briefly for `AgentDaemon` exponential-backoff loop to reconnect and re-register
    let mut watch2 = client.watch_events(Some(&sess_id), 0).await.unwrap();
    let act2 = client
        .enqueue_session_message(
            &sess_id,
            QueueKind::Pending,
            EnqueueSessionMessageRequest::from_text(
                "Verify daemon reconnected after server restart",
            ),
        )
        .await
        .unwrap();
    let act2_id = act2.spawned_activation_id.unwrap();

    while let Some(Ok(env)) = watch2.next().await {
        if env.activation_id.as_ref() == Some(&act2_id)
            && matches!(env.event, SessionEvent::ActivationCompleted { .. })
        {
            break;
        }
    }

    // 2. Now close `sess_id` via `patch_session` (`DesiredSessionPhase::Closed`)
    // and verify that `AgentDaemon` receives `CleanupSession` and kills `bg_pid`!
    let patched = client
        .patch_session(
            &sess_id,
            PatchSessionSpecRequest {
                desired_phase: Some(DesiredSessionPhase::Closed),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(patched.status.phase, SessionPhase::Closed);

    // Wait up to 1s for the background process group to be killed and session temp dir removed
    let session_tmp = base_tmp.join("tmp").join("sessions").join(sess_id.as_str());
    let mut killed = false;
    for _ in 0..20 {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let still_alive = std::process::Command::new("kill")
            .arg("-0")
            .arg(bg_pid.to_string())
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        if !still_alive && !session_tmp.exists() {
            killed = true;
            break;
        }
    }
    assert!(
        killed,
        "session-scoped background process pid {bg_pid} and session tmp dir {:?} must be cleaned up when session is closed",
        session_tmp
    );

    d_cancel.cancel();
    server_cancel_2.cancel();
    let _ = std::fs::remove_dir_all(&base_tmp);
}

#[tokio::test]
async fn test_session_background_process_api_list_and_manual_stop_across_idle_activation() {
    let shell_wasm_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../extensions/shell/target/wasm32-wasip2/release/ragent_shell_extension.wasm");
    if !shell_wasm_path.exists() {
        return;
    }

    let store = SqliteStore::open_in_memory().unwrap();
    let state = ApiServerState::new(store, 5000);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let server_cancel = CancellationToken::new();
    let addr = serve_tcp(listener, state, server_cancel.clone())
        .await
        .unwrap();
    let server_url = format!("http://{addr}");
    let client = RagentsClient::new(&server_url);

    let tmp = tempfile::tempdir().unwrap();
    let ws_root = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_root).unwrap();

    let mut cfg = make_daemon_cfg(
        "node_bg_api",
        &server_url,
        vec!["gpt-4.1"],
        tmp.path().join("node_bg_api"),
    );
    cfg.executor_mode = ExecutorMode::Subprocess;
    cfg.allowed_workspace_dirs.push(ws_root.clone());
    install_test_cluster_wasm(
        &client,
        "shell",
        &shell_wasm_path,
        serde_json::json!({}),
        vec![],
        vec![],
    )
    .await;

    struct StartOneBgBackend {
        step: std::sync::atomic::AtomicUsize,
    }
    #[async_trait]
    impl ModelBackend for StartOneBgBackend {
        async fn create_response(
            &self,
            _endpoint: &ModelEndpointConfig,
            _request: CreateResponseBody,
        ) -> Result<ResponseResource, CoreError> {
            let n = self.step.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n == 0 {
                Ok(make_openresponses_resource(
                    "resp_bg_start",
                    "gpt-4.1",
                    vec![Item::FunctionCall {
                        id: Some("fc_bg_s".into()),
                        call_id: "call_bg_s".into(),
                        name: "shell".into(),
                        arguments: serde_json::json!({
                            "command": "sleep 30",
                            "wait": false,
                            "lifecycle": "session"
                        })
                        .to_string(),
                        status: None,
                    }],
                    None,
                ))
            } else {
                Ok(make_openresponses_resource(
                    "resp_bg_done",
                    "gpt-4.1",
                    vec![Item::assistant_message("started")],
                    None,
                ))
            }
        }
    }

    let daemon_cancel = CancellationToken::new();
    let daemon = AgentDaemon::new(cfg).with_model_backend(Arc::new(StartOneBgBackend {
        step: std::sync::atomic::AtomicUsize::new(0),
    }));
    daemon.start(daemon_cancel.clone()).await.unwrap();

    let created = client
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_bg_api_1")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_bg_api"),
                    workspace_path: ws_root.clone(),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: Some("System".to_string()),
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text("launch bg")),
        })
        .await
        .unwrap();
    let sess_id = SessionId::new(created.session.metadata.id);
    let act_id = created.spawned_activation_id.unwrap();

    let mut watch = client.watch_events(Some(&sess_id), 0).await.unwrap();
    while let Some(Ok(env)) = watch.next().await {
        if env.activation_id.as_ref() == Some(&act_id)
            && matches!(env.event, SessionEvent::ActivationCompleted { .. })
        {
            break;
        }
    }

    // Activation is now idle, yet `lifecycle = session` process must still be listed as running
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    let listed = client.list_session_processes(&sess_id).await.unwrap();
    assert!(listed.node_online);
    assert_eq!(listed.processes.len(), 1);
    let proc_info = &listed.processes[0];
    assert_eq!(proc_info.phase, ManagedProcessPhase::Running);
    assert_eq!(proc_info.command, "sleep 30");
    assert_eq!(proc_info.lifecycle, ProcessLifecycle::Session);
    assert!(proc_info.duration_ms >= 50);
    let os_pid = proc_info.pid;

    // Manually stop via HTTP API -> apiserver -> daemon tunnel -> ProcessManager::stop_process
    let stopped = client
        .stop_session_process(&sess_id, proc_info.process_id.as_str())
        .await
        .unwrap();
    assert!(stopped.ok, "stop failed: {:?}", stopped.error);
    assert_eq!(
        stopped.process.as_ref().map(|p| p.phase),
        Some(ManagedProcessPhase::Killed)
    );

    // `BackgroundProcessExited` event must be streamed via SSE immediately
    let mut saw_exit_event = false;
    while let Ok(Some(Ok(env))) =
        tokio::time::timeout(std::time::Duration::from_secs(2), watch.next()).await
    {
        if let SessionEvent::BackgroundProcessExited { process } = env.event {
            if process.process_id == proc_info.process_id {
                assert_eq!(process.phase, ManagedProcessPhase::Killed);
                saw_exit_event = true;
                break;
            }
        }
    }
    assert!(saw_exit_event, "expected BackgroundProcessExited SSE event");

    // Process list now reflects `Killed`
    let listed_after = client.list_session_processes(&sess_id).await.unwrap();
    assert_eq!(listed_after.processes.len(), 1);
    assert_eq!(listed_after.processes[0].phase, ManagedProcessPhase::Killed);

    // OS process must no longer be alive
    if let Some(pid) = os_pid {
        let alive = std::process::Command::new("kill")
            .arg("-0")
            .arg(pid.to_string())
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        assert!(!alive, "stopped OS process pid {pid} should be dead");
    }

    daemon_cancel.cancel();
    server_cancel.cancel();
}
