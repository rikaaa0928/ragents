use super::*;

#[tokio::test]
async fn test_daemon_auto_discover_models_from_v1_models_endpoint() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // 1. Spawn a lightweight local HTTP server that responds to GET /v1/models
    let mock_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock");
    let mock_addr = mock_listener.local_addr().expect("mock addr");
    let mock_cancel = CancellationToken::new();
    let mock_cancel_clone = mock_cancel.clone();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = mock_cancel_clone.cancelled() => break,
                accept_res = mock_listener.accept() => {
                    if let Ok((mut stream, _)) = accept_res {
                        let mut buf = [0u8; 2048];
                        let n = stream.read(&mut buf).await.unwrap_or(0);
                        let req_str = String::from_utf8_lossy(&buf[..n]);
                        if req_str.starts_with("GET /v1/models ") {
                            let body = r#"{"object":"list","data":[{"id":"discovered-model-alpha"},{"id":"discovered-model-beta"},{"id":"configured-supplement-model"}]}"#;
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                body.len(),
                                body
                            );
                            let _ = stream.write_all(resp.as_bytes()).await;
                        } else {
                            let resp = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                            let _ = stream.write_all(resp.as_bytes()).await;
                        }
                    }
                }
            }
        }
    });

    // 2. Start apiserver
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = SqliteStore::open_in_memory().expect("open store");
    let state = ApiServerState::new(store, 5_000);
    let server_cancel = CancellationToken::new();
    let apiserver_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let apiserver_addr = serve_tcp(apiserver_listener, state, server_cancel.clone())
        .await
        .expect("serve");
    let server_url = format!("http://{apiserver_addr}");

    // 3. Configure daemon with auto_discover_models = true and one supplemented model ("configured-only-model" + "configured-supplement-model")
    let mut cfg = make_daemon_cfg(
        "node_autodiscover",
        &server_url,
        vec![],
        tmp.path().join("node_autodiscover"),
    );
    cfg.auto_discover_models = true;
    cfg.default_model = Some("configured-supplement-model".to_string());
    cfg.models.insert(
        "configured-supplement-model".to_string(),
        LocalModelConfig {
            base_url: format!("http://{mock_addr}"),
            api_key: Some("sk-test".to_string()),
            api_key_env: None,
            extra_headers: BTreeMap::new(),
            default_temperature: Some(0.42),
            default_max_output_tokens: Some(4096),
        },
    );
    cfg.models.insert(
        "configured-only-model".to_string(),
        LocalModelConfig {
            base_url: format!("http://{mock_addr}"),
            api_key: Some("sk-test".to_string()),
            api_key_env: None,
            extra_headers: BTreeMap::new(),
            default_temperature: Some(0.1),
            default_max_output_tokens: Some(1024),
        },
    );

    let seen_inputs = Arc::new(Mutex::new(Vec::new()));
    let daemon_cancel = CancellationToken::new();
    let daemon = AgentDaemon::new(cfg).with_model_backend(Arc::new(QueueModelBackend {
        tag: "autodiscover".to_string(),
        seen_inputs: seen_inputs.clone(),
    }));
    daemon
        .start(daemon_cancel.clone())
        .await
        .expect("start daemon");

    // 4. Verify node registration in apiserver includes BOTH discovered models and configured supplement models
    let client = RagentsClient::new(&server_url);
    let nodes = client.list_nodes().await.expect("list nodes");
    assert_eq!(nodes.len(), 1);
    let supported = &nodes[0].status.supported_models;
    assert!(supported.contains(&"discovered-model-alpha".to_string()));
    assert!(supported.contains(&"discovered-model-beta".to_string()));
    assert!(supported.contains(&"configured-supplement-model".to_string()));
    assert!(supported.contains(&"configured-only-model".to_string()));

    // 5. Verify a session requesting "discovered-model-alpha" is scheduled and executed cleanly
    let created = client
        .create_session(CreateSessionRequest {
            session_id: None,
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Floating {
                    node_selector: BTreeMap::new(),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: None,
                model: Some(ModelRequestSpec::new("discovered-model-alpha")),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text(
                "hello discovered model",
            )),
        })
        .await
        .expect("create session on discovered model");

    let act_id = created.spawned_activation_id.unwrap();
    let mut completed = false;
    for _ in 0..80 {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        if let Some(act) = client.get_activation(&act_id).await.unwrap() {
            if act.status.phase == ActivationPhase::Succeeded {
                completed = true;
                break;
            }
        }
    }
    assert!(
        completed,
        "activation on discovered model must be scheduled and succeed"
    );

    daemon_cancel.cancel();
    server_cancel.cancel();
    mock_cancel.cancel();
}

#[tokio::test]
async fn test_daemon_allowed_workspace_dirs_restriction_and_default_tmp() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let store = SqliteStore::open_in_memory().expect("open store");
    let state = ApiServerState::new(store.clone(), 5_000);
    let server_cancel = CancellationToken::new();

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = serve_tcp(listener, state, server_cancel.clone())
        .await
        .expect("serve");
    let server_url = format!("http://{addr}");
    let client = RagentsClient::new(&server_url);

    let mut cfg = make_daemon_cfg(
        "node_ws_guard",
        &server_url,
        vec!["gpt-4.1"],
        tmp.path().join("daemon_tmp"),
    );
    cfg.executor_mode = ExecutorMode::InProcess;
    // Configure `/a/b/c,/a/b/d` — `/tmp` must also be included automatically by default!
    cfg.allowed_workspace_dirs = parse_workspace_dirs_csv("/a/b/c,/a/b/d");

    // 1. Direct unit validation checks on DaemonConfig
    assert!(
        cfg.validate_workspace_path(std::path::Path::new("/a/b/c/agent_1"))
            .is_ok(),
        "subdirectory of /a/b/c must be allowed"
    );
    assert!(
        cfg.validate_workspace_path(std::path::Path::new("/a/b/d/project/sub"))
            .is_ok(),
        "subdirectory of /a/b/d must be allowed"
    );
    assert!(
        cfg.validate_workspace_path(std::path::Path::new("/tmp/my_agent_ws"))
            .is_ok(),
        "/tmp must be allowed by default"
    );
    assert!(
        cfg.validate_workspace_path(std::path::Path::new("/a/b/e/forbidden"))
            .is_err(),
        "/a/b/e must be rejected"
    );
    assert!(
        cfg.validate_workspace_path(std::path::Path::new("/a/b/c/../e/escape"))
            .is_err(),
        ".. path traversal escaping /a/b/c must be rejected"
    );
    assert!(
        cfg.validate_workspace_path(std::path::Path::new("/a/b/cde"))
            .is_err(),
        "sibling prefix /a/b/cde must not match /a/b/c"
    );

    // 2. Start daemon and verify `create_session` on apiserver rejects disallowed `workspace_path`
    let daemon_cancel = CancellationToken::new();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let daemon = AgentDaemon::new(cfg).with_model_backend(Arc::new(QueueModelBackend {
        tag: "ws_guard".to_string(),
        seen_inputs: seen,
    }));
    daemon
        .start(daemon_cancel.clone())
        .await
        .expect("start daemon");

    let nodes = client.list_nodes().await.expect("list nodes");
    assert_eq!(nodes.len(), 1);
    assert!(nodes[0]
        .status
        .allowed_workspace_dirs
        .contains(&"/a/b/c".to_string()));
    assert!(nodes[0]
        .status
        .allowed_workspace_dirs
        .contains(&"/a/b/d".to_string()));
    let expected_tmp =
        ragents_protocol::normalize_and_resolve_workspace_path(std::path::Path::new("/tmp"))
            .to_string_lossy()
            .to_string();
    assert!(nodes[0]
        .status
        .allowed_workspace_dirs
        .contains(&expected_tmp));

    // Disallowed workspace `/var/forbidden_ws` must be rejected at session creation time
    let bad_res = client
        .create_session(CreateSessionRequest {
            session_id: None,
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_ws_guard"),
                    workspace_path: std::path::PathBuf::from("/var/forbidden_ws"),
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
        .await;
    assert!(
        bad_res.is_err(),
        "creating a session with workspace outside allowed_workspace_dirs must fail"
    );

    // Allowed workspace under `/tmp` (and `/private/tmp` on macOS) must succeed
    let ok_res = client
        .create_session(CreateSessionRequest {
            session_id: None,
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_ws_guard"),
                    workspace_path: std::path::PathBuf::from("/private/tmp/allowed_sub_ws"),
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
        .await;
    assert!(
        ok_res.is_ok(),
        "creating a session under allowed /tmp (/private/tmp) dir must succeed"
    );

    daemon_cancel.cancel();
    server_cancel.cancel();
}

#[tokio::test]
async fn test_four_segment_system_prompt_ssot_permissions_and_disabled_tools() {
    let agents_md_wasm = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(
        "../../extensions/agents_md/target/wasm32-wasip2/release/ragent_agents_md_extension.wasm",
    );
    let editor_wasm = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(
        "../../extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm",
    );
    if !agents_md_wasm.exists() || !editor_wasm.exists() {
        return;
    }

    let tmp = tempfile::tempdir().expect("tempdir");
    let ws_dir = tmp.path().join("ws_ssot");
    std::fs::create_dir_all(&ws_dir).unwrap();
    std::fs::write(ws_dir.join("AGENTS.md"), "Workspace Rule: Use uv only.").unwrap();

    let store = SqliteStore::open_in_memory().expect("open store");
    store
        .set_cluster_system_prompt("Cluster Base Prompt v1")
        .expect("set cluster prompt");
    let state = ApiServerState::new(store.clone(), 5_000);
    let server_cancel = CancellationToken::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = serve_tcp(listener, state, server_cancel.clone())
        .await
        .expect("serve");
    let server_url = format!("http://{addr}");

    let mut cfg = make_daemon_cfg(
        "node_ssot",
        &server_url,
        vec!["gpt-4.1"],
        tmp.path().join("node_ssot"),
    );
    cfg.executor_mode = ExecutorMode::InProcess;
    cfg.default_system_prompt = "Node Environment Prompt (macOS)".to_string();
    cfg.allowed_workspace_dirs.push(tmp.path().to_path_buf());
    install_test_cluster_wasm_store(
        &store,
        "agents_md",
        &agents_md_wasm,
        serde_json::json!({}),
        vec![],
        vec![],
    );
    install_test_cluster_wasm_store(
        &store,
        "file_editor",
        &editor_wasm,
        serde_json::json!({}),
        vec![],
        vec![],
    );

    struct InspectingBackend {
        seen_instructions: Mutex<Vec<String>>,
        seen_tools: Mutex<Vec<Vec<String>>>,
    }

    #[async_trait::async_trait]
    impl ModelBackend for InspectingBackend {
        async fn create_response(
            &self,
            _endpoint: &ragents_core::ModelEndpointConfig,
            request: openresponses_rust::CreateResponseBody,
        ) -> Result<openresponses_rust::ResponseResource, CoreError> {
            self.seen_instructions
                .lock()
                .unwrap()
                .push(request.instructions.unwrap_or_default());
            let tool_names: Vec<String> = request
                .tools
                .unwrap_or_default()
                .into_iter()
                .map(|t| match t {
                    openresponses_rust::Tool::Function { name, .. } => name,
                    _ => String::new(),
                })
                .collect();
            self.seen_tools.lock().unwrap().push(tool_names);
            Ok(make_openresponses_resource(
                "resp_ssot",
                "gpt-4.1",
                vec![Item::assistant_message("Done.")],
                None,
            ))
        }
    }

    let backend = Arc::new(InspectingBackend {
        seen_instructions: Mutex::new(Vec::new()),
        seen_tools: Mutex::new(Vec::new()),
    });
    let daemon_cancel = CancellationToken::new();
    let daemon = AgentDaemon::new(cfg).with_model_backend(backend.clone());
    daemon.start(daemon_cancel.clone()).await.unwrap();

    let client = RagentsClient::new(&server_url);
    let created = client
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_ssot")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_ssot"),
                    workspace_path: ws_dir.clone(),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: Some("Client Role Prompt: Architect".to_string()),
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest {
                content: vec![openresponses_rust::MessageContent::InputText {
                    text: "hello".to_string(),
                }],
                tool_policy: QueueToolPolicy::with_disabled(["write".to_string()]),
                metadata: BTreeMap::new(),
                model_override: None,
            }),
        })
        .await
        .unwrap();

    let act_id = created.spawned_activation_id.unwrap();
    for _ in 0..60 {
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        if let Some(act) = client.get_activation(&act_id).await.unwrap() {
            if act.status.phase == ActivationPhase::Succeeded {
                break;
            }
        }
    }

    let sess = client
        .get_session(&SessionId::new("sess_ssot"))
        .await
        .unwrap()
        .unwrap();
    let parts = sess
        .status
        .latest_prompt_parts
        .expect("latest_prompt_parts must be persisted on SessionStatus");
    assert_eq!(parts.system_prompt, "Cluster Base Prompt v1");
    assert_eq!(parts.node_prompt, "Node Environment Prompt (macOS)");
    assert_eq!(parts.client_prompt, "Client Role Prompt: Architect");
    assert!(parts
        .extension_prompts
        .get("agents_md")
        .unwrap()
        .contains("Workspace Rule: Use uv only."));

    let seen_inst = backend.seen_instructions.lock().unwrap();
    assert_eq!(seen_inst.len(), 1);
    assert_eq!(seen_inst[0], parts.assemble());

    let seen_t = backend.seen_tools.lock().unwrap();
    assert!(seen_t[0].contains(&"read".to_string()));
    assert!(
        !seen_t[0].contains(&"write".to_string()),
        "write was in disabled_tools and must be stripped"
    );
    assert_eq!(sess.status.effective_tools, seen_t[0]);
    drop(seen_t);
    drop(seen_inst);

    // Restart daemon with an updated `default_system_prompt` in `daemon.toml` and verify that
    // `NodeStatus.effective_node_prompt` and bound `SessionStatus.latest_prompt_parts.node_prompt` refresh immediately.
    daemon_cancel.cancel();
    let mut cfg2 = make_daemon_cfg(
        "node_ssot",
        &server_url,
        vec!["gpt-4.1"],
        tmp.path().join("node_ssot"),
    );
    cfg2.executor_mode = ExecutorMode::InProcess;
    cfg2.default_system_prompt = "Node Environment Prompt v2 (Updated on Restart)".to_string();
    cfg2.allowed_workspace_dirs.push(tmp.path().to_path_buf());
    let daemon2_cancel = CancellationToken::new();
    let daemon2 = AgentDaemon::new(cfg2).with_model_backend(backend.clone());
    daemon2.start(daemon2_cancel.clone()).await.unwrap();

    let nodes = client.list_nodes().await.unwrap();
    let node_ssot = nodes
        .iter()
        .find(|n| n.metadata.id == "node_ssot")
        .expect("node_ssot present");
    assert_eq!(
        node_ssot.status.effective_node_prompt,
        "Node Environment Prompt v2 (Updated on Restart)"
    );

    let sess_after = client
        .get_session(&SessionId::new("sess_ssot"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        sess_after.status.latest_prompt_parts.unwrap().node_prompt,
        "Node Environment Prompt v2 (Updated on Restart)"
    );

    daemon2_cancel.cancel();
    server_cancel.cancel();
}

#[tokio::test]
async fn test_centralized_cluster_models_direct_invocation_and_local_override() {
    use axum::{
        http::HeaderMap,
        routing::{get, post},
        Json, Router,
    };
    use ragents_apiserver::{ApiserverConfig, ApiserverProviderConfig, ClusterModelCatalog};

    let cluster_calls: Arc<Mutex<Vec<(String, String, Option<String>)>>> =
        Arc::new(Mutex::new(Vec::new()));
    let local_calls: Arc<Mutex<Vec<(String, String, Option<String>)>>> =
        Arc::new(Mutex::new(Vec::new()));

    // 1. Mock Cluster OpenResponses Provider (`/v1/models` + `/v1/responses`)
    let cluster_calls_ref = cluster_calls.clone();
    let cluster_router = Router::new()
        .route(
            "/v1/models",
            get(|| async {
                Json(serde_json::json!({
                    "data": [
                        { "id": "cluster-pro" },
                        { "id": "cluster-fast" }
                    ]
                }))
            }),
        )
        .route(
            "/v1/responses",
            post(
                move |headers: HeaderMap, Json(body): Json<serde_json::Value>| {
                    let calls = cluster_calls_ref.clone();
                    async move {
                        let auth = headers
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        let extra = headers
                            .get("x-cluster-provider")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        let model = body
                            .get("model")
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .to_string();
                        calls.lock().unwrap().push((model.clone(), auth, extra));
                        let resp = make_openresponses_resource(
                            "resp_cluster_1",
                            &model,
                            vec![Item::assistant_message(format!("cluster handled {model}"))],
                            None,
                        );
                        Json(resp)
                    }
                },
            ),
        );
    let cluster_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cluster_addr = cluster_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(cluster_listener, cluster_router).await;
    });

    // 2. Mock Node-Local Override OpenResponses Provider (`/v1/responses`)
    let local_calls_ref = local_calls.clone();
    let local_router = Router::new().route(
        "/v1/responses",
        post(
            move |headers: HeaderMap, Json(body): Json<serde_json::Value>| {
                let calls = local_calls_ref.clone();
                async move {
                    let auth = headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    let model = body
                        .get("model")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    calls.lock().unwrap().push((model.clone(), auth, None));
                    let resp = make_openresponses_resource(
                        "resp_local_1",
                        &model,
                        vec![Item::assistant_message(format!(
                            "local override handled {model}"
                        ))],
                        None,
                    );
                    Json(resp)
                }
            },
        ),
    );
    let local_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_addr = local_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(local_listener, local_router).await;
    });

    // 3. Start api-server with centralized ClusterModelCatalog
    let mut extra_headers = BTreeMap::new();
    extra_headers.insert(
        "x-cluster-provider".to_string(),
        "rosetta-central".to_string(),
    );
    let apiserver_cfg = ApiserverConfig {
        auto_discover_models: true,
        default_model: Some("cluster-pro".to_string()),
        providers: vec![ApiserverProviderConfig {
            name: Some("central".to_string()),
            base_url: format!("http://{cluster_addr}"),
            api_key: Some("sk-cluster-secret".to_string()),
            api_key_env: None,
            extra_headers,
            default_temperature: Some(0.15),
            default_max_output_tokens: Some(4096),
        }],
        models: BTreeMap::new(),
        extensions: Default::default(),
    };
    let catalog = Arc::new(ClusterModelCatalog::from_config(apiserver_cfg));
    let store = SqliteStore::open_in_memory().unwrap();
    catalog.refresh(Some(&store)).await.unwrap();

    let state = ApiServerState::new_with_catalog(store, 10_000, catalog);
    let server_cancel = CancellationToken::new();
    let api_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api_addr = serve_tcp(api_listener, state, server_cancel.clone())
        .await
        .unwrap();
    let server_url = format!("http://{api_addr}");
    let client = RagentsClient::new(&server_url);

    // 4. Start daemon with ZERO local models (pure cluster-model mode) + 1 local override for `cluster-fast`
    let tmp = tempfile::tempdir().unwrap();
    let mut local_models = BTreeMap::new();
    local_models.insert(
        "cluster-fast".to_string(),
        LocalModelConfig {
            base_url: format!("http://{local_addr}"),
            api_key: Some("sk-node-local-secret".to_string()),
            api_key_env: None,
            extra_headers: BTreeMap::new(),
            default_temperature: None,
            default_max_output_tokens: None,
        },
    );
    let mut daemon_cfg = DaemonConfig::default_cluster("node_central_test", &server_url);
    daemon_cfg.temp_root_dir = tmp.path().join("daemon_tmp");
    daemon_cfg.auto_discover_models = false;
    daemon_cfg.models = local_models;
    daemon_cfg
        .allowed_workspace_dirs
        .push(tmp.path().to_path_buf());

    let daemon_cancel = CancellationToken::new();
    let daemon = AgentDaemon::new(daemon_cfg);
    daemon.start(daemon_cancel.clone()).await.unwrap();

    let mut events_rx = client.watch_events(None, 0).await.unwrap();

    // 5a. Run session with omitted model -> inherits `cluster-pro` and calls cluster endpoint directly!
    let created_default = client
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_cluster_default")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Floating {
                    node_selector: BTreeMap::new(),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: None,
                model: None,
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text(
                "hello cluster default",
            )),
        })
        .await
        .unwrap();
    let act1_id = created_default.spawned_activation_id.unwrap();
    while let Some(Ok(env)) = events_rx.next().await {
        if env.activation_id.as_ref() == Some(&act1_id)
            && matches!(env.event, SessionEvent::ActivationCompleted { .. })
        {
            break;
        }
    }

    // 5b. Run session with `cluster-fast` -> daemon must use its node-local override!
    let created_local = client
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_local_override")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Floating {
                    node_selector: BTreeMap::new(),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: None,
                model: Some(ModelRequestSpec::new("cluster-fast")),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text(
                "hello local override",
            )),
        })
        .await
        .unwrap();
    let act2_id = created_local.spawned_activation_id.unwrap();
    while let Some(Ok(env)) = events_rx.next().await {
        if env.activation_id.as_ref() == Some(&act2_id)
            && matches!(env.event, SessionEvent::ActivationCompleted { .. })
        {
            break;
        }
    }

    let c_calls = cluster_calls.lock().unwrap();
    assert_eq!(c_calls.len(), 1);
    assert_eq!(c_calls[0].0, "cluster-pro");
    assert_eq!(c_calls[0].1, "Bearer sk-cluster-secret");
    assert_eq!(c_calls[0].2.as_deref(), Some("rosetta-central"));

    let l_calls = local_calls.lock().unwrap();
    assert_eq!(l_calls.len(), 1);
    assert_eq!(l_calls[0].0, "cluster-fast");
    assert_eq!(l_calls[0].1, "Bearer sk-node-local-secret");

    daemon_cancel.cancel();
    server_cancel.cancel();
}
