use super::*;
use async_trait::async_trait;
use chrono::{Duration, Utc};
use futures::StreamExt;
use openresponses_rust::{CreateResponseBody, Item, ResponseResource};
use ragents_apiserver::{serve_tcp, ApiServerState, SqliteStore};
use ragents_client::RagentsClient;
use ragents_core::{make_openresponses_resource, CoreError, ModelBackend, ModelEndpointConfig};
use ragents_protocol::*;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

struct QueueModelBackend {
    tag: String,
    seen_inputs: Arc<Mutex<Vec<usize>>>,
}

#[async_trait]
impl ModelBackend for QueueModelBackend {
    async fn create_response(
        &self,
        _endpoint: &ModelEndpointConfig,
        request: CreateResponseBody,
    ) -> Result<ResponseResource, CoreError> {
        let count = match &request.input {
            Some(openresponses_rust::Input::Items(items)) => items.len(),
            _ => 0,
        };
        self.seen_inputs.lock().unwrap().push(count);
        Ok(make_openresponses_resource(
            &format!("resp_{}", self.tag),
            request.model.as_deref().unwrap_or("gpt-4.1"),
            vec![Item::assistant_message(format!(
                "reply from {} (context_items={})",
                self.tag, count
            ))],
            None,
        ))
    }
}

fn make_daemon_cfg(
    node_id: &str,
    server_url: &str,
    models: Vec<&str>,
    temp_root: std::path::PathBuf,
) -> DaemonConfig {
    let mut model_map = BTreeMap::new();
    for m in &models {
        model_map.insert(
            m.to_string(),
            LocalModelConfig {
                base_url: format!("http://{node_id}.internal/v1"),
                api_key: Some(format!("sk-secret-{node_id}")),
                api_key_env: None,
                extra_headers: BTreeMap::new(),
                default_temperature: Some(0.1),
                default_max_output_tokens: Some(2048),
            },
        );
    }
    DaemonConfig {
        node_id: NodeId::new(node_id),
        server_url: server_url.to_string(),
        auth_token: None,
        executor_mode: ExecutorMode::Subprocess,
        max_concurrent_runners: 4,
        max_turns: None,
        max_tool_calls_per_turn: DEFAULT_MAX_TOOL_CALLS_PER_TURN,
        default_system_prompt: format!("System prompt from {node_id}"),
        default_model: models.first().map(|s| s.to_string()),
        temp_root_dir: temp_root.clone(),
        extensions_dir: temp_root.join("extensions"),
        max_cached_extension_versions: 3,
        allowed_workspace_dirs: {
            let mut dirs = default_allowed_workspace_dirs();
            let env_tmp =
                ragents_protocol::normalize_and_resolve_workspace_path(&std::env::temp_dir());
            if !dirs.contains(&env_tmp) {
                dirs.push(env_tmp);
            }
            dirs
        },
        labels: BTreeMap::new(),
        taints: Vec::new(),
        auto_discover_models: false,
        use_cluster_models: true,
        models: model_map,
        default_permissions: PermissionPolicyLayer::default(),
        parallel: ParallelDaemonConfig::default(),
    }
}

fn compute_sha256_file(path: &std::path::Path) -> String {
    use sha2::{Digest, Sha256};
    let bytes = std::fs::read(path).expect("read wasm file");
    let mut h = Sha256::new();
    h.update(&bytes);
    format!("{:x}", h.finalize())
}

async fn install_test_cluster_wasm(
    client: &RagentsClient,
    name: &str,
    path: &std::path::Path,
    config: serde_json::Value,
    allowed_dirs: Vec<String>,
    filter_env: Vec<String>,
) {
    let sha256 = compute_sha256_file(path);
    client
        .install_cluster_extension(&InstallClusterExtensionRequest {
            id: CanonicalExtensionId::parse(name).unwrap(),
            version_req: None,
            wasm_url: Some(format!("file://{}", path.display())),
            mirrors: vec![],
            sha256: Some(sha256),
            version: Some(SemVer::parse("1.0.0").unwrap()),
            wit_version: Some("^1.0.0".to_string()),
            enabled: Some(true),
            config: Some(config),
            allowed_dirs: Some(allowed_dirs),
            filter_env: Some(filter_env),
        })
        .await
        .expect("install test cluster extension");
}

fn install_test_cluster_wasm_store(
    store: &SqliteStore,
    name: &str,
    path: &std::path::Path,
    config: serde_json::Value,
    allowed_dirs: Vec<String>,
    filter_env: Vec<String>,
) {
    let sha256 = compute_sha256_file(path);
    store
        .upsert_cluster_extension(ClusterExtensionSpec {
            id: CanonicalExtensionId::parse(name).unwrap(),
            kind: ExtensionKind::SessionWasm,
            version: SemVer::parse("1.0.0").unwrap(),
            version_track: None,
            wasm_url: format!("file://{}", path.display()),
            mirrors: vec![],
            sha256,
            wit_version: "^1.0.0".to_string(),
            enabled: true,
            config,
            allowed_dirs,
            filter_env,
        })
        .expect("upsert cluster extension");
}

#[tokio::test]
async fn test_multi_daemon_floating_failover_and_context_continuity() {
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

    let cancel_a = CancellationToken::new();
    let seen_a = Arc::new(Mutex::new(Vec::new()));
    let daemon_a = AgentDaemon::new(make_daemon_cfg(
        "node_a",
        &server_url,
        vec!["claude-sonnet-4"],
        tmp.path().join("node_a"),
    ))
    .with_model_backend(Arc::new(QueueModelBackend {
        tag: "node_a".to_string(),
        seen_inputs: seen_a.clone(),
    }));
    daemon_a
        .start(cancel_a.clone())
        .await
        .expect("start node_a");

    let created = client
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_floating_cluster")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Floating {
                    node_selector: BTreeMap::new(),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: None,
                model: Some(ModelRequestSpec::new("claude-sonnet-4")),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text("hello turn 1")),
        })
        .await
        .expect("create floating session");

    let sess_id = SessionId::new(created.session.metadata.id);
    let mut watch = client
        .watch_events(Some(&sess_id), 0)
        .await
        .expect("watch events");

    while let Some(Ok(env)) = watch.next().await {
        if matches!(env.event, SessionEvent::ActivationCompleted { .. }) {
            break;
        }
    }

    cancel_a.cancel();
    store
        .patrol_expired_leases(Utc::now() + Duration::seconds(15))
        .expect("expire node_a");

    let cancel_b = CancellationToken::new();
    let seen_b = Arc::new(Mutex::new(Vec::new()));
    let daemon_b = AgentDaemon::new(make_daemon_cfg(
        "node_b",
        &server_url,
        vec!["claude-sonnet-4"],
        tmp.path().join("node_b"),
    ))
    .with_model_backend(Arc::new(QueueModelBackend {
        tag: "node_b".to_string(),
        seen_inputs: seen_b.clone(),
    }));
    daemon_b
        .start(cancel_b.clone())
        .await
        .expect("start node_b");

    let act2 = client
        .enqueue_session_message(
            &sess_id,
            QueueKind::Pending,
            EnqueueSessionMessageRequest::from_text("hello turn 2 after failover"),
        )
        .await
        .expect("enqueue turn 2 message");
    let act2_id = act2
        .spawned_activation_id
        .expect("idle session spawns turn 2 activation");

    while let Some(Ok(env)) = watch.next().await {
        if env.activation_id.as_ref() == Some(&act2_id)
            && matches!(env.event, SessionEvent::ActivationCompleted { .. })
        {
            break;
        }
    }

    assert_eq!(*seen_a.lock().unwrap(), vec![1]);
    assert_eq!(*seen_b.lock().unwrap(), vec![3]);

    let updated_sess = client
        .get_session(&sess_id)
        .await
        .unwrap()
        .expect("session exists");
    assert_eq!(
        updated_sess.status.bound_node_id,
        Some(NodeId::new("node_b"))
    );
    assert_eq!(updated_sess.status.effective_context_item_count, 4);

    cancel_b.cancel();
    server_cancel.cancel();
}

struct InspectingRawBackend {
    captured_endpoint: Arc<Mutex<Option<ModelEndpointConfig>>>,
    captured_raw_json: Arc<Mutex<Option<serde_json::Value>>>,
}

#[async_trait]
impl ModelBackend for InspectingRawBackend {
    async fn create_response(
        &self,
        endpoint: &ModelEndpointConfig,
        request: CreateResponseBody,
    ) -> Result<ResponseResource, CoreError> {
        let raw = serde_json::to_value(&request)?;
        self.create_response_raw(endpoint, raw).await
    }

    async fn create_response_raw(
        &self,
        endpoint: &ModelEndpointConfig,
        request_json: serde_json::Value,
    ) -> Result<ResponseResource, CoreError> {
        *self.captured_endpoint.lock().unwrap() = Some(endpoint.clone());
        *self.captured_raw_json.lock().unwrap() = Some(request_json);
        Ok(make_openresponses_resource(
            "resp_intercepted",
            "gpt-4.1",
            vec![Item::assistant_message("original model answer")],
            None,
        ))
    }
}

#[tokio::test]
async fn test_daemon_model_interceptor_mutates_params_headers_and_vendor_fields() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let store = SqliteStore::open_in_memory().expect("open store");
    let state = ApiServerState::new(store, 30_000);
    let server_cancel = CancellationToken::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = serve_tcp(listener, state, server_cancel.clone())
        .await
        .unwrap();
    let server_url = format!("http://{addr}");
    let client = RagentsClient::new(&server_url);

    let _ = std::fs::create_dir_all("/tmp/ragents-ipc");
    let sock_path =
        std::path::PathBuf::from(format!("/tmp/ragents-ipc/ext_{}.sock", std::process::id()));
    let _ = std::fs::remove_file(&sock_path);
    let uds_listener = tokio::net::UnixListener::bind(&sock_path).unwrap();
    let sock_path_clone = sock_path.clone();

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = uds_listener.accept().await {
            let (r, mut w) = stream.split();
            let mut lines = BufReader::new(r).lines();
            if let Ok(Some(line)) = lines.next_line().await {
                let inv: ControlHookInvocation = serde_json::from_str(&line).unwrap();
                let reply = match inv.hook_name.as_str() {
                    "before_model_request" => {
                        let mut input: ModelRequestInterceptInput =
                            serde_json::from_value(inv.payload).unwrap();
                        if let Some(obj) = input.request_body.as_object_mut() {
                            obj.insert("temperature".to_string(), serde_json::json!(0.15));
                            obj.insert("thinking_budget".to_string(), serde_json::json!(4096));
                        }
                        let mut headers = BTreeMap::new();
                        headers.insert(
                            "x-gateway-trace".to_string(),
                            "trace-from-uds-interceptor".to_string(),
                        );
                        let outcome = ModelRequestInterceptOutcome::Continue {
                            request_body: Some(input.request_body),
                            override_base_url: None,
                            upsert_headers: headers,
                            override_api_key: Some("sk-dynamic-rotated-token".to_string()),
                        };
                        ControlHookResult {
                            ok: true,
                            output: serde_json::to_value(outcome).unwrap(),
                            error: None,
                        }
                    }
                    "after_model_response" => {
                        let mut input: ModelResponseInterceptInput =
                            serde_json::from_value(inv.payload).unwrap();
                        input.response.output = vec![Item::assistant_message(
                            "post-processed by after_model_response interceptor",
                        )];
                        let outcome = ModelResponseInterceptOutcome::Continue {
                            response: Some(Box::new(input.response)),
                        };
                        ControlHookResult {
                            ok: true,
                            output: serde_json::to_value(outcome).unwrap(),
                            error: None,
                        }
                    }
                    _ => ControlHookResult {
                        ok: true,
                        output: serde_json::Value::Null,
                        error: None,
                    },
                };
                let mut out_str = serde_json::to_string(&reply).unwrap();
                out_str.push('\n');
                let _ = w.write_all(out_str.as_bytes()).await;
            }
        }
        let _ = std::fs::remove_file(sock_path_clone);
    });

    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = DaemonConfig::default_local("node_intercept", &server_url);
    cfg.temp_root_dir = tmp.path().join("tmp");
    cfg.extensions_dir = tmp.path().join("extensions");

    client
        .upsert_cluster_interceptor(&UpsertClusterInterceptorRequest {
            id: "uds-model-tuner".to_string(),
            extension_id: None,
            version_req: None,
            wasm_url: None,
            mirrors: vec![],
            sha256: None,
            version: None,
            allowed_dirs: vec![],
            webhook_endpoint: Some(format!("unix://{}", sock_path.display())),
            hooks: vec![
                DaemonHookKind::BeforeModelRequest,
                DaemonHookKind::AfterModelResponse,
            ],
            priority: Some(10),
            timeout_ms: Some(2000),
            fail_policy: Some(ExtensionFailPolicy::FailClosed),
            enabled: Some(true),
            config: Some(serde_json::json!({})),
        })
        .await
        .unwrap();

    let captured_ep = Arc::new(Mutex::new(None));
    let captured_json = Arc::new(Mutex::new(None));
    let daemon = AgentDaemon::new(cfg).with_model_backend(Arc::new(InspectingRawBackend {
        captured_endpoint: captured_ep.clone(),
        captured_raw_json: captured_json.clone(),
    }));

    let d_cancel = CancellationToken::new();
    daemon.start(d_cancel.clone()).await.unwrap();

    let mut watch = client.watch_events(None, 0).await.unwrap();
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
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text(
                "test model interceptor",
            )),
        })
        .await
        .unwrap();

    let sess_id = SessionId::new(created.session.metadata.id);
    let act_id = created.spawned_activation_id.unwrap();

    while let Some(Ok(env)) = watch.next().await {
        if env.activation_id.as_ref() == Some(&act_id)
            && matches!(env.event, SessionEvent::ActivationCompleted { .. })
        {
            break;
        }
    }

    let ep = captured_ep
        .lock()
        .unwrap()
        .clone()
        .expect("endpoint captured");
    assert_eq!(ep.api_key, "sk-dynamic-rotated-token");
    assert_eq!(
        ep.extra_headers.get("x-gateway-trace").map(|s| s.as_str()),
        Some("trace-from-uds-interceptor")
    );

    let raw_body = captured_json
        .lock()
        .unwrap()
        .clone()
        .expect("body captured");
    assert_eq!(raw_body.get("temperature"), Some(&serde_json::json!(0.15)));
    assert_eq!(
        raw_body.get("thinking_budget"),
        Some(&serde_json::json!(4096))
    );
    let meta = raw_body.get("metadata").expect("metadata injected");
    assert_eq!(
        meta.get("ragents.session_id").and_then(|v| v.as_str()),
        Some(sess_id.as_str())
    );
    assert_eq!(
        meta.get("ragents.activation_id").and_then(|v| v.as_str()),
        Some(act_id.as_str())
    );
    assert!(meta
        .get("ragents.turn_id")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .starts_with("turn_"));

    let ctx = client.get_session_context(&sess_id).await.unwrap();
    let last_text = ragents_core::extract_item_text(ctx.effective_items.last().unwrap());
    assert_eq!(
        last_text,
        "post-processed by after_model_response interceptor"
    );

    d_cancel.cancel();
    server_cancel.cancel();
}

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
async fn test_three_session_context_compaction_and_multi_generation_chain() {
    use std::path::PathBuf;
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let compaction_wasm = manifest_dir.join(
        "../../extensions/compaction/target/wasm32-wasip2/release/ragent_compaction_extension.wasm",
    );
    let file_editor_wasm = manifest_dir.join(
        "../../extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm",
    );
    assert!(
        compaction_wasm.exists(),
        "ragent_compaction_extension.wasm must be built"
    );
    assert!(
        file_editor_wasm.exists(),
        "ragent_file_editor_extension.wasm must be built"
    );

    let store = SqliteStore::open_in_memory().unwrap();
    let state = ApiServerState::new(store, 5000);
    let server_cancel = CancellationToken::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = serve_tcp(listener, state, server_cancel.clone())
        .await
        .unwrap();
    let server_url = format!("http://{addr}");
    let client = RagentsClient::new(&server_url);

    struct CompactionTestBackend {
        step: Mutex<usize>,
    }

    #[async_trait::async_trait]
    impl ModelBackend for CompactionTestBackend {
        async fn create_response(
            &self,
            _endpoint: &ModelEndpointConfig,
            request: CreateResponseBody,
        ) -> Result<ResponseResource, CoreError> {
            let role = request
                .metadata
                .as_ref()
                .and_then(|m| m.get("ragents.role"))
                .map(|s| s.as_str())
                .unwrap_or("working");

            let input_json = serde_json::to_string(&request.input).unwrap_or_default();

            if role == "compaction_worker" {
                let is_incremental = input_json.contains("<previous-summary>");
                let summary_text = if is_incremental {
                    "## Goal\nBuild & verify multi-generation compacted service.\n\n## Progress\n### Done\n- [x] Read config.toml and wrote output_v1.txt\n- [x] Read schema.sql and edited output_v1.txt in generation 2"
                } else {
                    "## Goal\nBuild & verify compacted service.\n\n## Progress\n### Done\n- [x] Read config.toml and wrote output_v1.txt"
                };
                return Ok(make_openresponses_resource(
                    &format!("resp_compact_{}", uuid::Uuid::now_v7()),
                    "gpt-4.1",
                    vec![Item::assistant_message(summary_text)],
                    None,
                ));
            }

            let current = {
                let mut g = self.step.lock().unwrap();
                *g += 1;
                *g
            };

            let items = match current {
                1 => vec![
                    Item::FunctionCall {
                        id: None,
                        call_id: "call_read_1".into(),
                        name: "read".into(),
                        arguments: serde_json::json!({ "path": "config.toml" }).to_string(),
                        status: None,
                    },
                    Item::FunctionCall {
                        id: None,
                        call_id: "call_write_1".into(),
                        name: "write".into(),
                        arguments: serde_json::json!({
                            "path": "output_v1.txt",
                            "content": "initial content payload that adds enough tokens to the conversation history for compaction testing."
                        })
                        .to_string(),
                        status: None,
                    },
                ],
                2 => vec![Item::FunctionCall {
                    id: None,
                    call_id: "call_read_verify_1".into(),
                    name: "read".into(),
                    arguments: serde_json::json!({ "path": "output_v1.txt" }).to_string(),
                    status: None,
                }],
                3 => {
                    // At step 3, `sess_1` has compacted into `sess_2`!
                    // Verify `request.input` starts with `[Compaction Summary]` from `sess_compact_1`!
                    assert!(
                        input_json.contains("[Compaction Summary]"),
                        "step 3 on sess_2 must start with [Compaction Summary], got: {input_json}"
                    );
                    assert!(
                        input_json.contains("<read-files>\\nconfig.toml\\n</read-files>"),
                        "step 3 summary must track read-only config.toml: {input_json}"
                    );
                    assert!(
                        input_json.contains("<modified-files>\\noutput_v1.txt\\n</modified-files>"),
                        "step 3 summary must track modified output_v1.txt: {input_json}"
                    );
                    vec![Item::assistant_message(
                        "Completed phase 1 after first automatic compaction.",
                    )]
                }
                4 => vec![
                    Item::FunctionCall {
                        id: None,
                        call_id: "call_read_2".into(),
                        name: "read".into(),
                        arguments: serde_json::json!({ "path": "schema.sql" }).to_string(),
                        status: None,
                    },
                    Item::FunctionCall {
                        id: None,
                        call_id: "call_edit_2".into(),
                        name: "edit".into(),
                        arguments: serde_json::json!({
                            "path": "output_v1.txt",
                            "edits": [{
                                "old_text": "initial content payload",
                                "new_text": "updated generation 2 payload"
                            }]
                        })
                        .to_string(),
                        status: None,
                    },
                ],
                5 => vec![Item::FunctionCall {
                    id: None,
                    call_id: "call_read_verify_2".into(),
                    name: "read".into(),
                    arguments: serde_json::json!({ "path": "output_v1.txt" }).to_string(),
                    status: None,
                }],
                _ => {
                    // Step 6 runs on `sess_3` (generation 2 compaction)!
                    assert!(
                        input_json.contains("edited output_v1.txt in generation 2"),
                        "step 6 on sess_3 must contain generation 2 updated summary: {input_json}"
                    );
                    assert!(
                        input_json.contains("config.toml") && input_json.contains("schema.sql"),
                        "step 6 summary must preserve cumulative read_files across generations: {input_json}"
                    );
                    vec![Item::assistant_message(
                        "Completed phase 2 on sess_3 after second consecutive compaction.",
                    )]
                }
            };

            let reported_total_tokens = if current == 2 || current == 5 {
                500
            } else {
                60
            };

            Ok(make_openresponses_resource(
                &format!("resp_work_{current}"),
                "gpt-4.1",
                items,
                Some(openresponses_rust::Usage {
                    input_tokens: reported_total_tokens - 20,
                    output_tokens: 20,
                    total_tokens: reported_total_tokens,
                    input_tokens_details: openresponses_rust::InputTokensDetails {
                        cached_tokens: 0,
                    },
                    output_tokens_details: openresponses_rust::OutputTokensDetails {
                        reasoning_tokens: 0,
                    },
                }),
            ))
        }
    }

    let tmp = tempfile::Builder::new()
        .prefix("ragents-compact-")
        .tempdir_in("/tmp")
        .unwrap();
    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();
    std::fs::write(
        ws_dir.join("config.toml"),
        "port = 8080\nmode = 'production'\ndescription = 'configuration file with enough text to contribute tokens'\n",
    )
    .unwrap();
    std::fs::write(
        ws_dir.join("schema.sql"),
        "CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL, details TEXT);\n",
    )
    .unwrap();

    let mut cfg = DaemonConfig::default_local("node_compact", &server_url);
    cfg.temp_root_dir = tmp.path().join("tmp");
    cfg.extensions_dir = tmp.path().join("extensions");
    install_test_cluster_wasm(
        &client,
        "file_editor",
        &file_editor_wasm,
        serde_json::json!({}),
        vec![],
        vec![],
    )
    .await;
    install_test_cluster_wasm(
        &client,
        "compaction",
        &compaction_wasm,
        serde_json::json!({
            "enabled": true,
            "trigger_tokens": 400,
            "keep_recent_tokens": 25
        }),
        vec![],
        vec![],
    )
    .await;

    let daemon = AgentDaemon::new(cfg).with_model_backend(Arc::new(CompactionTestBackend {
        step: Mutex::new(0),
    }));
    let d_cancel = CancellationToken::new();
    daemon.start(d_cancel.clone()).await.unwrap();

    let mut watch = client.watch_events(None, 0).await.unwrap();

    let created = client
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_gen0")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_compact"),
                    workspace_path: ws_dir.clone(),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: Some("You are a helpful coding agent.".into()),
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text(
                "Please inspect config.toml and write output_v1.txt with the initial payload.",
            )),
        })
        .await
        .unwrap();

    let sess_1_id = SessionId::new(created.session.metadata.id);
    assert_eq!(sess_1_id.as_str(), "sess_gen0");

    // Wait for `SessionCompacted` on `sess_1`, and then `ActivationCompleted` on `sess_2`!
    let mut compact_1_id: Option<SessionId> = None;
    let mut sess_2_id: Option<SessionId> = None;
    let mut cont_act_1_id: Option<ActivationId> = None;

    while let Some(Ok(env)) = watch.next().await {
        if let SessionEvent::SessionCompacted {
            ref from_session_id,
            ref compaction_session_id,
            ref continued_session_id,
            ref continued_activation_id,
            compaction_generation,
            ..
        } = env.event
        {
            assert_eq!(from_session_id, &sess_1_id);
            assert_eq!(compaction_generation, 1);
            compact_1_id = Some(compaction_session_id.clone());
            sess_2_id = Some(continued_session_id.clone());
            cont_act_1_id = Some(continued_activation_id.clone());
        }
        if let Some(ref target_act) = cont_act_1_id {
            if env.activation_id.as_ref() == Some(target_act)
                && matches!(env.event, SessionEvent::ActivationCompleted { .. })
            {
                break;
            }
        }
    }

    let compact_1_id = compact_1_id.expect("compact_1_id emitted");
    let sess_2_id = sess_2_id.expect("sess_2_id emitted");

    // Verify bidirectional lineage across `sess_1 <-> compact_1 <-> sess_2`
    let s1 = client.get_session(&sess_1_id).await.unwrap().unwrap();
    let sc1 = client.get_session(&compact_1_id).await.unwrap().unwrap();
    let s2 = client.get_session(&sess_2_id).await.unwrap().unwrap();

    assert_eq!(s1.status.phase, SessionPhase::Closed);
    assert_eq!(
        s1.status.compaction.compaction_session_id.as_ref(),
        Some(&compact_1_id)
    );
    assert_eq!(
        s1.status.compaction.continued_in_session_id.as_ref(),
        Some(&sess_2_id)
    );

    assert_eq!(sc1.status.phase, SessionPhase::Closed);
    assert_eq!(sc1.status.compaction.role, SessionRole::CompactionWorker);
    assert_eq!(sc1.status.compaction.generation, 1);
    assert_eq!(
        sc1.status.compaction.compacted_from_session_id.as_ref(),
        Some(&sess_1_id)
    );
    assert_eq!(
        sc1.status.compaction.continued_in_session_id.as_ref(),
        Some(&sess_2_id)
    );

    assert_eq!(s2.status.phase, SessionPhase::Open);
    assert_eq!(s2.status.compaction.role, SessionRole::Working);
    assert_eq!(s2.status.compaction.generation, 1);
    assert_eq!(
        s2.status.compaction.compacted_from_session_id.as_ref(),
        Some(&sess_1_id)
    );
    assert_eq!(
        s2.status.compaction.compaction_session_id.as_ref(),
        Some(&compact_1_id)
    );
    assert_eq!(s2.spec.sources.len(), 2);
    assert_eq!(s2.spec.sources[0].kind, SessionSourceKind::SummaryOf);
    assert_eq!(s2.spec.sources[0].session_id, compact_1_id);
    assert_eq!(s2.spec.sources[1].kind, SessionSourceKind::ContinuedFrom);
    assert_eq!(s2.spec.sources[1].session_id, sess_1_id);

    // Now submit a second task targeting `sess_1_id` (verifying automatic compaction-chain routing to `sess_2`!)
    // which will trigger a second consecutive compaction (`sess_2 -> compact_2 -> sess_3`, generation = 2)!
    let act_phase2 = client
        .enqueue_session_message(
            &sess_1_id,
            QueueKind::Pending,
            EnqueueSessionMessageRequest::from_text(
                "Now read schema.sql and update output_v1.txt for phase 2.",
            ),
        )
        .await
        .unwrap();
    // Because `sess_1` was compacted into `sess_2`, `enqueue_session_message` automatically routed it to `sess_2`!
    assert_eq!(act_phase2.message.session_id, sess_2_id);

    let mut compact_2_id: Option<SessionId> = None;
    let mut sess_3_id: Option<SessionId> = None;
    let mut cont_act_2_id: Option<ActivationId> = None;

    while let Some(Ok(env)) = watch.next().await {
        if let SessionEvent::SessionCompacted {
            ref from_session_id,
            ref compaction_session_id,
            ref continued_session_id,
            ref continued_activation_id,
            compaction_generation,
            ..
        } = env.event
        {
            if from_session_id == &sess_2_id {
                assert_eq!(compaction_generation, 2);
                compact_2_id = Some(compaction_session_id.clone());
                sess_3_id = Some(continued_session_id.clone());
                cont_act_2_id = Some(continued_activation_id.clone());
            }
        }
        if let Some(ref target_act) = cont_act_2_id {
            if env.activation_id.as_ref() == Some(target_act)
                && matches!(env.event, SessionEvent::ActivationCompleted { .. })
            {
                break;
            }
        }
    }

    let compact_2_id = compact_2_id.expect("compact_2_id emitted");
    let sess_3_id = sess_3_id.expect("sess_3_id emitted");

    let s2_after = client.get_session(&sess_2_id).await.unwrap().unwrap();
    let sc2 = client.get_session(&compact_2_id).await.unwrap().unwrap();
    let s3 = client.get_session(&sess_3_id).await.unwrap().unwrap();

    assert_eq!(s2_after.status.phase, SessionPhase::Closed);
    assert_eq!(
        s2_after.status.compaction.continued_in_session_id.as_ref(),
        Some(&sess_3_id)
    );
    assert_eq!(sc2.status.compaction.role, SessionRole::CompactionWorker);
    assert_eq!(sc2.status.compaction.generation, 2);

    // Verify `compact_2`'s input prompt included `<previous-summary>` from `compact_1`!
    let sc2_ctx = client.get_session_context(&compact_2_id).await.unwrap();
    let sc2_prompt_json = serde_json::to_string(&sc2_ctx.effective_items[0]).unwrap();
    assert!(
        sc2_prompt_json.contains("<previous-summary>"),
        "generation 2 compaction prompt must contain <previous-summary>: {sc2_prompt_json}"
    );

    // Verify `sess_3` has generation 2 and flat 2-entry `sources` (`SummaryOf(compact_2)` + `ContinuedFrom(sess_2)`)
    assert_eq!(s3.status.phase, SessionPhase::Open);
    assert_eq!(s3.status.compaction.generation, 2);
    assert_eq!(
        s3.status.compaction.compacted_from_session_id.as_ref(),
        Some(&sess_2_id)
    );
    assert_eq!(
        s3.status.compaction.compaction_session_id.as_ref(),
        Some(&compact_2_id)
    );
    assert_eq!(s3.spec.sources.len(), 2);
    assert_eq!(s3.spec.sources[0].session_id, compact_2_id);
    assert_eq!(s3.spec.sources[1].session_id, sess_2_id);

    d_cancel.cancel();
    server_cancel.cancel();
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
async fn test_session_history_extension_list_search_read_and_workspace_isolation() {
    use std::path::PathBuf;
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let session_history_wasm = manifest_dir.join(
        "../../extensions/session_history/target/wasm32-wasip2/release/ragent_session_history_extension.wasm",
    );
    assert!(
        session_history_wasm.exists(),
        "ragent_session_history_extension.wasm must exist"
    );

    let tmp = tempfile::tempdir().expect("tempdir");
    let ws_shared = tmp.path().join("ws_shared");
    let ws_other = tmp.path().join("ws_other");
    std::fs::create_dir_all(&ws_shared).unwrap();
    std::fs::create_dir_all(&ws_other).unwrap();

    let store = SqliteStore::open_in_memory().unwrap();
    let state = ApiServerState::new(store, 5000);
    let server_cancel = CancellationToken::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = serve_tcp(listener, state, server_cancel.clone())
        .await
        .unwrap();
    let server_url = format!("http://{addr}");
    let client = RagentsClient::new(&server_url);

    let mut cfg = make_daemon_cfg(
        "node_hist",
        &server_url,
        vec!["gpt-4.1"],
        tmp.path().join("node_tmp"),
    );
    cfg.executor_mode = ExecutorMode::InProcess;
    cfg.allowed_workspace_dirs.push(tmp.path().to_path_buf());

    struct ScriptedModelBackend {
        step: std::sync::Mutex<usize>,
    }

    #[async_trait]
    impl ModelBackend for ScriptedModelBackend {
        async fn create_response(
            &self,
            _endpoint: &ModelEndpointConfig,
            req: CreateResponseBody,
        ) -> Result<ResponseResource, CoreError> {
            let step = {
                let mut g = self.step.lock().unwrap();
                let cur = *g;
                *g += 1;
                cur
            };

            let items = match step {
                // Step 0: Session A (Agent Alpha) produces an assistant message with a distinctive token
                0 => vec![Item::assistant_message(
                    "Alpha diagnosed CUDA_OUT_OF_MEMORY_SIG_7788 in train_model.py line 142.",
                )],
                // Step 1: Session Other (in `ws_other`) produces a secret token
                1 => vec![Item::assistant_message(
                    "Other workspace secret SECRET_OTHER_WS_9999.",
                )],
                // Step 2: Session B (Agent Beta in `ws_shared`) calls list + search + read (including cross-ws attempt)
                2 => vec![
                    Item::FunctionCall {
                        id: Some("fc_list".into()),
                        call_id: "call_hist_list".into(),
                        name: "session_history_list".into(),
                        arguments: serde_json::json!({}).to_string(),
                        status: None,
                    },
                    Item::FunctionCall {
                        id: Some("fc_search".into()),
                        call_id: "call_hist_search".into(),
                        name: "session_history_search".into(),
                        arguments: serde_json::json!({
                            "query": "CUDA_OUT_OF_MEMORY_SIG_7788"
                        })
                        .to_string(),
                        status: None,
                    },
                    Item::FunctionCall {
                        id: Some("fc_read_alpha".into()),
                        call_id: "call_hist_read_alpha".into(),
                        name: "session_history_read".into(),
                        arguments: serde_json::json!({
                            "session_id": "sess_alpha",
                            "around_index": 1,
                            "context_window": 2
                        })
                        .to_string(),
                        status: None,
                    },
                    Item::FunctionCall {
                        id: Some("fc_read_other".into()),
                        call_id: "call_hist_read_other".into(),
                        name: "session_history_read".into(),
                        arguments: serde_json::json!({
                            "session_id": "sess_other_ws"
                        })
                        .to_string(),
                        status: None,
                    },
                ],
                // Step 3: Session B completes turn after receiving tool outputs
                _ => {
                    let _ = req;
                    vec![Item::assistant_message("Beta inspected Alpha's history.")]
                }
            };

            Ok(make_openresponses_resource(
                &format!("resp_{step}"),
                "gpt-4.1",
                items,
                None,
            ))
        }
    }

    let d_cancel = CancellationToken::new();
    let daemon = AgentDaemon::new(cfg).with_model_backend(Arc::new(ScriptedModelBackend {
        step: std::sync::Mutex::new(0),
    }));
    daemon.start(d_cancel.clone()).await.unwrap();

    let mut events_rx = client.watch_events(None, 0).await.unwrap();
    async fn wait_for_act(
        act_id: ActivationId,
        rx: &mut futures::stream::BoxStream<
            'static,
            Result<SessionEventEnvelope, ragents_client::ClientError>,
        >,
    ) {
        while let Some(Ok(env)) = rx.next().await {
            if env.activation_id.as_ref() == Some(&act_id)
                && matches!(env.event, SessionEvent::ActivationCompleted { .. })
            {
                break;
            }
        }
    }

    // 1. Create and run `sess_alpha` in `ws_shared`
    let mut alpha_labels = BTreeMap::new();
    alpha_labels.insert("ragents.chat.agent_name".into(), "Alpha".into());
    let created_alpha = client
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_alpha")),
            labels: alpha_labels,
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_hist"),
                    workspace_path: ws_shared.clone(),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: Some("Alpha prompt".into()),
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text(
                "Investigate OOM in train_model.py",
            )),
        })
        .await
        .unwrap();
    wait_for_act(created_alpha.spawned_activation_id.unwrap(), &mut events_rx).await;

    // 2. Create and run `sess_other_ws` in `ws_other`
    let created_other = client
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_other_ws")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_hist"),
                    workspace_path: ws_other.clone(),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: Some("Other prompt".into()),
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text(
                "Secret task in other workspace",
            )),
        })
        .await
        .unwrap();
    wait_for_act(created_other.spawned_activation_id.unwrap(), &mut events_rx).await;

    // 3. Create and run `sess_beta` in `ws_shared` with `session_history` extension
    let mut beta_labels = BTreeMap::new();
    beta_labels.insert("ragents.chat.agent_name".into(), "Beta".into());
    install_test_cluster_wasm(
        &client,
        "session_history",
        &session_history_wasm,
        serde_json::json!({}),
        vec![],
        vec![],
    )
    .await;
    let created_beta = client
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_beta")),
            labels: beta_labels,
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_hist"),
                    workspace_path: ws_shared.clone(),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: Some("Beta prompt".into()),
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text(
                "Check what Alpha found",
            )),
        })
        .await
        .unwrap();
    wait_for_act(created_beta.spawned_activation_id.unwrap(), &mut events_rx).await;

    // Inspect Beta's effective context to verify the outputs of all 4 tool calls!
    let beta_ctx = client
        .get_session_context(&SessionId::new("sess_beta"))
        .await
        .unwrap();
    let extract_tool_out = |cid: &str| -> String {
        beta_ctx
            .effective_items
            .iter()
            .find_map(|it| match it {
                Item::FunctionCallOutput {
                    call_id,
                    output: openresponses_rust::FunctionOutput::Text(t),
                    ..
                } if call_id == cid => Some(t.clone()),
                _ => None,
            })
            .unwrap_or_else(|| panic!("missing tool output for {cid}"))
    };

    let list_out = extract_tool_out("call_hist_list");
    assert!(
        list_out.contains("sess_alpha") && list_out.contains("agent=Alpha"),
        "list output must contain sess_alpha: {list_out}"
    );
    assert!(
        !list_out.contains("sess_other_ws"),
        "list output must NOT contain session from another workspace: {list_out}"
    );

    let search_out = extract_tool_out("call_hist_search");
    assert!(
        search_out.contains("sess_alpha")
            && search_out.contains("item_index: 1")
            && search_out.contains("CUDA_OUT_OF_MEMORY_SIG_7788"),
        "search output must locate item_index 1 in sess_alpha: {search_out}"
    );

    let read_alpha_out = extract_tool_out("call_hist_read_alpha");
    assert!(
        read_alpha_out.contains("Investigate OOM in train_model.py")
            && read_alpha_out.contains("CUDA_OUT_OF_MEMORY_SIG_7788"),
        "read output must include Alpha's conversation items: {read_alpha_out}"
    );

    let read_other_out = extract_tool_out("call_hist_read_other");
    assert!(
        read_other_out.contains("outside the current workspace scope")
            && !read_other_out.contains("SECRET_OTHER_WS_9999"),
        "reading a session from another workspace must be rejected: {read_other_out}"
    );

    d_cancel.cancel();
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

#[tokio::test]
async fn test_permissions_extension_disallows_allow_once_and_passive_allow_once_works() {
    let manifest_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let perms_wasm = manifest_dir.join(
        "../../extensions/permissions/target/wasm32-wasip2/release/ragent_permissions_extension.wasm",
    );
    let file_editor_wasm = manifest_dir.join(
        "../../extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm",
    );
    if !perms_wasm.exists() || !file_editor_wasm.exists() {
        return;
    }

    struct ScriptedBackend {
        script: Arc<Mutex<Vec<ResponseResource>>>,
    }
    #[async_trait]
    impl ModelBackend for ScriptedBackend {
        async fn create_response(
            &self,
            _endpoint: &ModelEndpointConfig,
            _request: CreateResponseBody,
        ) -> Result<ResponseResource, CoreError> {
            let mut guard = self.script.lock().unwrap();
            if guard.is_empty() {
                return Err(CoreError::ResponseFailed(
                    "no more scripted responses".into(),
                ));
            }
            Ok(guard.remove(0))
        }
    }

    let tmp = tempfile::tempdir().expect("tempdir");
    let ws_root = tmp.path().join("ws");
    let external_dir = tmp.path().join("external_once");
    std::fs::create_dir_all(&ws_root).unwrap();
    std::fs::create_dir_all(&external_dir).unwrap();
    let target_file = external_dir.join("note.txt");

    let store = SqliteStore::open_in_memory().expect("open store");
    let state = ApiServerState::new(store, 5_000);
    let server_cancel = CancellationToken::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = serve_tcp(listener, state, server_cancel.clone())
        .await
        .unwrap();
    let server_url = format!("http://{addr}");

    let script = Arc::new(Mutex::new(vec![
        // Activation 1, Turn 1: request_permission
        make_openresponses_resource(
            "resp_once_1",
            "gpt-4.1",
            vec![Item::FunctionCall {
                id: Some("fc_1".into()),
                call_id: "call_1".into(),
                name: "request_permission".into(),
                arguments: serde_json::json!({
                    "capability": "file_write",
                    "target": target_file.to_string_lossy(),
                    "reason": "Need single write to external_once/note.txt"
                })
                .to_string(),
                status: None,
            }],
            None,
        ),
        // Activation 1, Turn 2: write (covered by AllowActivation without prompting again)
        make_openresponses_resource(
            "resp_act_2",
            "gpt-4.1",
            vec![Item::FunctionCall {
                id: Some("fc_2".into()),
                call_id: "call_2".into(),
                name: "write".into(),
                arguments: serde_json::json!({
                    "path": target_file.to_string_lossy(),
                    "content": "first write via allow_activation"
                })
                .to_string(),
                status: None,
            }],
            None,
        ),
        make_openresponses_resource(
            "resp_act_3",
            "gpt-4.1",
            vec![Item::assistant_message("Activation 1 done.")],
            None,
        ),
        // Activation 2, Turn 1: passive write (AllowActivation expired -> prompts -> AllowOnce!)
        make_openresponses_resource(
            "resp_once_1",
            "gpt-4.1",
            vec![Item::FunctionCall {
                id: Some("fc_3".into()),
                call_id: "call_3".into(),
                name: "write".into(),
                arguments: serde_json::json!({
                    "path": target_file.to_string_lossy(),
                    "content": "second write via passive allow_once"
                })
                .to_string(),
                status: None,
            }],
            None,
        ),
        make_openresponses_resource(
            "resp_once_2",
            "gpt-4.1",
            vec![Item::assistant_message("Activation 2 done.")],
            None,
        ),
        // Activation 3, Turn 1: passive write again (AllowOnce did not persist -> AllowSession!)
        make_openresponses_resource(
            "resp_sess_1",
            "gpt-4.1",
            vec![Item::FunctionCall {
                id: Some("fc_4".into()),
                call_id: "call_4".into(),
                name: "write".into(),
                arguments: serde_json::json!({
                    "path": target_file.to_string_lossy(),
                    "content": "third write via allow_session"
                })
                .to_string(),
                status: None,
            }],
            None,
        ),
        make_openresponses_resource(
            "resp_sess_2",
            "gpt-4.1",
            vec![Item::assistant_message("Activation 3 done.")],
            None,
        ),
        // Activation 4, Turn 1: write again (AllowSession persisted, so zero prompts!)
        make_openresponses_resource(
            "resp_sess_3",
            "gpt-4.1",
            vec![Item::FunctionCall {
                id: Some("fc_5".into()),
                call_id: "call_5".into(),
                name: "write".into(),
                arguments: serde_json::json!({
                    "path": target_file.to_string_lossy(),
                    "content": "fourth write persisted"
                })
                .to_string(),
                status: None,
            }],
            None,
        ),
        make_openresponses_resource(
            "resp_sess_4",
            "gpt-4.1",
            vec![Item::assistant_message("Activation 4 done.")],
            None,
        ),
    ]));

    let cfg = make_daemon_cfg(
        "node-perm-test",
        &server_url,
        vec!["gpt-4.1"],
        tmp.path().join("daemon_tmp"),
    );
    let daemon = AgentDaemon::new(cfg).with_model_backend(Arc::new(ScriptedBackend { script }));
    let daemon_cancel = CancellationToken::new();
    daemon.start(daemon_cancel.clone()).await.unwrap();

    let client = RagentsClient::new(server_url);
    let mut watch = client.watch_events(None, 0).await.unwrap();

    install_test_cluster_wasm(
        &client,
        "permissions",
        &perms_wasm,
        serde_json::json!({}),
        vec![],
        vec![],
    )
    .await;
    install_test_cluster_wasm(
        &client,
        "file_editor",
        &file_editor_wasm,
        serde_json::json!({}),
        vec![],
        vec![],
    )
    .await;
    let created = client
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_perm_one_shot")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node-perm-test"),
                    workspace_path: ws_root,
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
            initial_message: Some(EnqueueSessionMessageRequest::from_text("run activation 1")),
        })
        .await
        .unwrap();

    let sess_id = SessionId::new(created.session.metadata.id);
    let act1_id = created.spawned_activation_id.unwrap();
    let mut act1_perm_prompts = 0usize;

    while let Some(Ok(env)) = watch.next().await {
        if env.activation_id.as_ref() != Some(&act1_id) {
            continue;
        }
        match env.event {
            SessionEvent::PermissionRequested { request } => {
                act1_perm_prompts += 1;
                assert_eq!(request.extension_id.as_deref(), Some("permissions"));
                // AllowOnce must be rejected for explicit request_permission
                let mut disallowed = BTreeMap::new();
                disallowed.insert(
                    request.id.clone(),
                    PermissionResolutionSpec {
                        decision: PermissionDecision::AllowOnce,
                        override_path: None,
                        message: None,
                        responded_at: Utc::now(),
                    },
                );
                let bad = client
                    .patch_activation(
                        &act1_id,
                        PatchActivationSpecRequest {
                            desired_phase: None,
                            interaction_responses: disallowed,
                        },
                    )
                    .await;
                assert!(
                    bad.is_err(),
                    "apiserver must reject AllowOnce for explicit request_permission"
                );

                // AllowActivation succeeds and covers write_file within the same activation
                let mut responses = BTreeMap::new();
                responses.insert(
                    request.id,
                    PermissionResolutionSpec {
                        decision: PermissionDecision::AllowActivation,
                        override_path: None,
                        message: None,
                        responded_at: Utc::now(),
                    },
                );
                client
                    .patch_activation(
                        &act1_id,
                        PatchActivationSpecRequest {
                            desired_phase: None,
                            interaction_responses: responses,
                        },
                    )
                    .await
                    .unwrap();
            }
            SessionEvent::ActivationCompleted { .. } => break,
            SessionEvent::ActivationFailed { error, .. } => panic!("act1 failed: {error}"),
            _ => {}
        }
    }
    assert_eq!(
        act1_perm_prompts, 1,
        "request_permission AllowActivation must satisfy write in act1 with zero duplicate prompts"
    );
    assert_eq!(
        std::fs::read_to_string(&target_file).unwrap(),
        "first write via allow_activation"
    );

    // Activation 2: AllowActivation expired; passive write triggers prompt -> AllowOnce succeeds!
    let act2 = client
        .enqueue_session_message(
            &sess_id,
            QueueKind::Pending,
            EnqueueSessionMessageRequest::from_text("run activation 2"),
        )
        .await
        .unwrap();
    let act2_id = act2.spawned_activation_id.unwrap();
    let mut act2_perm_prompts = 0usize;

    while let Some(Ok(env)) = watch.next().await {
        if env.activation_id.as_ref() != Some(&act2_id) {
            continue;
        }
        match env.event {
            SessionEvent::PermissionRequested { request } => {
                act2_perm_prompts += 1;
                assert_eq!(request.extension_id.as_deref(), Some("file_editor"));
                let mut responses = BTreeMap::new();
                responses.insert(
                    request.id,
                    PermissionResolutionSpec {
                        decision: PermissionDecision::AllowOnce,
                        override_path: None,
                        message: None,
                        responded_at: Utc::now(),
                    },
                );
                client
                    .patch_activation(
                        &act2_id,
                        PatchActivationSpecRequest {
                            desired_phase: None,
                            interaction_responses: responses,
                        },
                    )
                    .await
                    .unwrap();
            }
            SessionEvent::ActivationCompleted { .. } => break,
            SessionEvent::ActivationFailed { error, .. } => panic!("act2 failed: {error}"),
            _ => {}
        }
    }
    assert_eq!(
        act2_perm_prompts, 1,
        "AllowActivation must expire before act2"
    );
    assert_eq!(
        std::fs::read_to_string(&target_file).unwrap(),
        "second write via passive allow_once"
    );

    // Activation 3: passive AllowOnce did not persist; write_file prompts again -> AllowSession!
    let act3 = client
        .enqueue_session_message(
            &sess_id,
            QueueKind::Pending,
            EnqueueSessionMessageRequest::from_text("run activation 3"),
        )
        .await
        .unwrap();
    let act3_id = act3.spawned_activation_id.unwrap();
    let mut act3_perm_prompts = 0usize;

    while let Some(Ok(env)) = watch.next().await {
        if env.activation_id.as_ref() != Some(&act3_id) {
            continue;
        }
        match env.event {
            SessionEvent::PermissionRequested { request } => {
                act3_perm_prompts += 1;
                let mut responses = BTreeMap::new();
                responses.insert(
                    request.id,
                    PermissionResolutionSpec {
                        decision: PermissionDecision::AllowSession,
                        override_path: None,
                        message: None,
                        responded_at: Utc::now(),
                    },
                );
                client
                    .patch_activation(
                        &act3_id,
                        PatchActivationSpecRequest {
                            desired_phase: None,
                            interaction_responses: responses,
                        },
                    )
                    .await
                    .unwrap();
            }
            SessionEvent::ActivationCompleted { .. } => break,
            SessionEvent::ActivationFailed { error, .. } => panic!("act3 failed: {error}"),
            _ => {}
        }
    }
    assert_eq!(
        act3_perm_prompts, 1,
        "passive AllowOnce must not persist into act3"
    );
    assert_eq!(
        std::fs::read_to_string(&target_file).unwrap(),
        "third write via allow_session"
    );

    // Activation 4: AllowSession persisted, so zero prompts!
    let act4 = client
        .enqueue_session_message(
            &sess_id,
            QueueKind::Pending,
            EnqueueSessionMessageRequest::from_text("run activation 4"),
        )
        .await
        .unwrap();
    let act4_id = act4.spawned_activation_id.unwrap();
    let mut act4_perm_prompts = 0usize;

    while let Some(Ok(env)) = watch.next().await {
        if env.activation_id.as_ref() != Some(&act4_id) {
            continue;
        }
        match env.event {
            SessionEvent::PermissionRequested { .. } => {
                act4_perm_prompts += 1;
            }
            SessionEvent::ActivationCompleted { .. } => break,
            SessionEvent::ActivationFailed { error, .. } => panic!("act4 failed: {error}"),
            _ => {}
        }
    }
    assert_eq!(act4_perm_prompts, 0, "AllowSession must persist into act4");
    assert_eq!(
        std::fs::read_to_string(&target_file).unwrap(),
        "fourth write persisted"
    );

    daemon_cancel.cancel();
    server_cancel.cancel();
}

#[tokio::test]
async fn test_concurrent_reads_same_external_dir_deduplicates_permission_ask() {
    let editor_wasm = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(
        "../../extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm",
    );
    if !editor_wasm.exists() {
        return;
    }

    let tmp = tempfile::tempdir().expect("tempdir");
    let ws_root = tmp.path().join("ws");
    let ext_dir = tmp.path().join("external_reads");
    std::fs::create_dir_all(&ws_root).unwrap();
    std::fs::create_dir_all(&ext_dir).unwrap();
    let file_a = ext_dir.join("a.txt");
    let file_b = ext_dir.join("b.txt");
    std::fs::write(&file_a, "alpha_content").unwrap();
    std::fs::write(&file_b, "beta_content").unwrap();

    let store = SqliteStore::open_in_memory().expect("open store");
    let state = ApiServerState::new(store.clone(), 5_000);
    let server_cancel = CancellationToken::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = serve_tcp(listener, state, server_cancel.clone())
        .await
        .expect("serve");
    let server_url = format!("http://{addr}");

    let script = Arc::new(Mutex::new(vec![
        make_openresponses_resource(
            "resp_1",
            "gpt-4.1",
            vec![
                Item::FunctionCall {
                    id: Some("fc_a".into()),
                    call_id: "call_read_a".into(),
                    name: "read".into(),
                    arguments: serde_json::json!({ "path": file_a.to_string_lossy() }).to_string(),
                    status: None,
                },
                Item::FunctionCall {
                    id: Some("fc_b".into()),
                    call_id: "call_read_b".into(),
                    name: "read".into(),
                    arguments: serde_json::json!({ "path": file_b.to_string_lossy() }).to_string(),
                    status: None,
                },
            ],
            None,
        ),
        make_openresponses_resource(
            "resp_2",
            "gpt-4.1",
            vec![Item::assistant_message("Both read.")],
            None,
        ),
    ]));

    let mut cfg = make_daemon_cfg(
        "node_dedup_ask",
        &server_url,
        vec!["gpt-4.1"],
        tmp.path().join("node_state"),
    );
    cfg.executor_mode = ExecutorMode::InProcess;
    cfg.allowed_workspace_dirs.push(tmp.path().to_path_buf());

    struct DedupAskBackend {
        script: Arc<Mutex<Vec<openresponses_rust::ResponseResource>>>,
    }
    #[async_trait::async_trait]
    impl ModelBackend for DedupAskBackend {
        async fn create_response(
            &self,
            _endpoint: &ragents_core::ModelEndpointConfig,
            _request: openresponses_rust::CreateResponseBody,
        ) -> Result<openresponses_rust::ResponseResource, CoreError> {
            let mut g = self.script.lock().unwrap();
            if g.is_empty() {
                return Err(CoreError::ResponseFailed(
                    "no more scripted responses".into(),
                ));
            }
            Ok(g.remove(0))
        }
    }

    let daemon = AgentDaemon::new(cfg).with_model_backend(Arc::new(DedupAskBackend { script }));
    let daemon_cancel = CancellationToken::new();
    daemon.start(daemon_cancel.clone()).await.unwrap();

    let client = RagentsClient::new(server_url);
    let mut watch = client.watch_events(None, 0).await.unwrap();

    install_test_cluster_wasm(
        &client,
        "file_editor",
        &editor_wasm,
        serde_json::json!({}),
        vec![],
        vec![],
    )
    .await;
    let created = client
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_dedup_ask")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_dedup_ask"),
                    workspace_path: ws_root,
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
            initial_message: Some(EnqueueSessionMessageRequest::from_text("read both files")),
        })
        .await
        .unwrap();

    let sess_id = SessionId::new(created.session.metadata.id);
    let act_id = created.spawned_activation_id.unwrap();

    let mut prompt_count = 0usize;
    while let Some(Ok(env)) = watch.next().await {
        if env.activation_id.as_ref() != Some(&act_id) {
            continue;
        }
        match env.event {
            SessionEvent::PermissionRequested { request } => {
                prompt_count += 1;
                let mut responses = BTreeMap::new();
                responses.insert(
                    request.id,
                    PermissionResolutionSpec {
                        decision: PermissionDecision::AllowSession,
                        override_path: None,
                        message: None,
                        responded_at: Utc::now(),
                    },
                );
                client
                    .patch_activation(
                        &act_id,
                        PatchActivationSpecRequest {
                            desired_phase: None,
                            interaction_responses: responses,
                        },
                    )
                    .await
                    .unwrap();
            }
            SessionEvent::ActivationCompleted { .. } => break,
            SessionEvent::ActivationFailed { error, .. } => panic!("activation failed: {error}"),
            _ => {}
        }
    }

    assert_eq!(
        prompt_count, 1,
        "concurrent reads in same directory must prompt only once"
    );

    let ctx = client.get_session_context(&sess_id).await.unwrap();
    let ctx_json = serde_json::to_string(&ctx.effective_items).unwrap();
    assert!(ctx_json.contains("alpha_content"), "{ctx_json}");
    assert!(ctx_json.contains("beta_content"), "{ctx_json}");

    daemon_cancel.cancel();
    server_cancel.cancel();
}

#[test]
fn test_write_covers_read_policy_and_workspace_grant_sync_clears_revokes() {
    let tmp = tempfile::tempdir().unwrap();
    let ws = tmp.path().join("ws");
    let sess_tmp = tmp.path().join("sess_tmp");
    let ext_dir = tmp.path().join("ext_dir");
    let ext_locked = ext_dir.join("locked");
    let ext_secret = ext_dir.join("secret");
    std::fs::create_dir_all(&ws).unwrap();
    std::fs::create_dir_all(&sess_tmp).unwrap();
    std::fs::create_dir_all(&ext_locked).unwrap();
    std::fs::create_dir_all(&ext_secret).unwrap();

    let policy = PermissionPolicyLayer {
        file_read: Some(RuleSet {
            allow: Some(vec![".".to_string()]),
            deny: Some(vec![ext_secret.to_string_lossy().into_owned()]),
            default: Some(DefaultPermissionDecision::Ask),
        }),
        file_write: Some(RuleSet {
            allow: Some(vec![
                ".".to_string(),
                ext_dir.to_string_lossy().into_owned(),
            ]),
            deny: Some(vec![ext_locked.to_string_lossy().into_owned()]),
            default: Some(DefaultPermissionDecision::Ask),
        }),
        ..Default::default()
    };

    // FileWrite allows FileRead in normal subdir
    assert_eq!(
        crate::permission::evaluate_capability_policy_with_extra_tmp(
            &policy,
            &ws,
            &sess_tmp,
            &[],
            &CapabilityRequest::FileRead {
                path: ext_dir.join("data.txt")
            },
        ),
        crate::permission::PolicyEvalResult::Allow
    );
    // Explicit file_read.deny still wins over file_write.allow
    assert_eq!(
        crate::permission::evaluate_capability_policy_with_extra_tmp(
            &policy,
            &ws,
            &sess_tmp,
            &[],
            &CapabilityRequest::FileRead {
                path: ext_secret.join("token.txt")
            },
        ),
        crate::permission::PolicyEvalResult::Deny
    );
    // file_write.deny blocks write-implied read (falls back to file_read default = Ask)
    assert_eq!(
        crate::permission::evaluate_capability_policy_with_extra_tmp(
            &policy,
            &ws,
            &sess_tmp,
            &[],
            &CapabilityRequest::FileRead {
                path: ext_locked.join("notes.txt")
            },
        ),
        crate::permission::PolicyEvalResult::Ask
    );
    // FileRead does NOT cover FileWrite
    let read_only_policy = PermissionPolicyLayer {
        file_read: Some(RuleSet {
            allow: Some(vec![ext_dir.to_string_lossy().into_owned()]),
            deny: None,
            default: Some(DefaultPermissionDecision::Ask),
        }),
        file_write: Some(RuleSet {
            allow: Some(vec![".".to_string()]),
            deny: None,
            default: Some(DefaultPermissionDecision::Ask),
        }),
        ..Default::default()
    };
    assert_eq!(
        crate::permission::evaluate_capability_policy_with_extra_tmp(
            &read_only_policy,
            &ws,
            &sess_tmp,
            &[],
            &CapabilityRequest::FileWrite {
                path: ext_dir.join("out.txt")
            },
        ),
        crate::permission::PolicyEvalResult::Ask
    );

    // capability_covered_by: FileWrite covers FileRead, FileRead does NOT cover FileWrite
    assert!(crate::permission::capability_covered_by(
        &CapabilityRequest::FileWrite {
            path: ext_dir.clone()
        },
        &CapabilityRequest::FileRead {
            path: ext_dir.join("sub/file.txt")
        },
        &ws,
    ));
    assert!(!crate::permission::capability_covered_by(
        &CapabilityRequest::FileRead {
            path: ext_dir.clone()
        },
        &CapabilityRequest::FileWrite {
            path: ext_dir.join("sub/file.txt")
        },
        &ws,
    ));

    // sync_grants_from_node_spec clears revoked workspace grants
    let daemon = AgentDaemon::new(make_daemon_cfg(
        "node_sync_revoke",
        "http://127.0.0.1:1",
        vec!["gpt-4.1"],
        tmp.path().join("node_sync_state"),
    ));
    let mut ws_layer = PermissionPolicyLayer::default();
    ws_layer.grant_capability(&CapabilityRequest::FileWrite {
        path: ext_dir.clone(),
    });
    let mut node_spec = NodeSpec::default();
    node_spec
        .workspace_permissions
        .insert(ws.to_string_lossy().into_owned(), ws_layer);
    daemon.sync_grants_from_node_spec(&node_spec);
    assert!(daemon
        .workspace_grants
        .lock()
        .unwrap()
        .get(&ws)
        .is_some_and(|v| !v.is_empty()));
    node_spec.workspace_permissions.clear();
    daemon.sync_grants_from_node_spec(&node_spec);
    assert!(daemon.workspace_grants.lock().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_allow_session_write_covers_subsequent_read_without_extra_prompt() {
    let tmp = tempfile::tempdir().unwrap();
    let ws = tmp.path().join("ws");
    let ext_dir = tmp.path().join("ext_rw");
    std::fs::create_dir_all(&ws).unwrap();
    std::fs::create_dir_all(&ext_dir).unwrap();
    let target_file = ext_dir.join("notes.txt");

    let editor_wasm = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/wasm32-wasip2/release/ragent_file_editor_extension.wasm");
    if !editor_wasm.exists() {
        return;
    }

    let store = SqliteStore::open_in_memory().unwrap();
    let state = ApiServerState::new(store, 10_000);
    let server_cancel = CancellationToken::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = serve_tcp(listener, state, server_cancel.clone())
        .await
        .unwrap();
    let server_url = format!("http://{addr}");
    let client = RagentsClient::new(&server_url);

    let mut cfg = make_daemon_cfg(
        "node_w_covers_r",
        &server_url,
        vec!["gpt-4.1"],
        tmp.path().join("node_state"),
    );
    cfg.executor_mode = ExecutorMode::InProcess;
    cfg.allowed_workspace_dirs.push(tmp.path().to_path_buf());

    let call1 = Item::FunctionCall {
        id: Some("fc_w".into()),
        call_id: "call_w".into(),
        name: "write".into(),
        arguments: serde_json::json!({
            "path": target_file.to_string_lossy(),
            "content": "hello_write_read"
        })
        .to_string(),
        status: None,
    };
    let call2 = Item::FunctionCall {
        id: Some("fc_r".into()),
        call_id: "call_r".into(),
        name: "read".into(),
        arguments: serde_json::json!({
            "path": target_file.to_string_lossy()
        })
        .to_string(),
        status: None,
    };
    let resp1 = make_openresponses_resource("resp_1", "gpt-4.1", vec![call1], None);
    let resp2 = make_openresponses_resource("resp_2", "gpt-4.1", vec![call2], None);
    let resp3 = make_openresponses_resource(
        "resp_3",
        "gpt-4.1",
        vec![Item::assistant_message("done")],
        None,
    );

    let script = Arc::new(Mutex::new(vec![resp1, resp2, resp3]));
    struct ScriptedBackend {
        script: Arc<Mutex<Vec<ResponseResource>>>,
    }
    #[async_trait]
    impl ModelBackend for ScriptedBackend {
        async fn create_response(
            &self,
            _endpoint: &ModelEndpointConfig,
            _request: CreateResponseBody,
        ) -> Result<ResponseResource, CoreError> {
            let mut g = self.script.lock().unwrap();
            if g.is_empty() {
                return Err(CoreError::ResponseFailed(
                    "no more scripted responses".into(),
                ));
            }
            Ok(g.remove(0))
        }
    }

    let daemon = AgentDaemon::new(cfg).with_model_backend(Arc::new(ScriptedBackend { script }));
    let daemon_cancel = CancellationToken::new();
    daemon.start(daemon_cancel.clone()).await.unwrap();

    install_test_cluster_wasm(
        &client,
        "file_editor",
        &editor_wasm,
        serde_json::json!({}),
        vec![],
        vec![],
    )
    .await;
    let mut watch = client.watch_events(None, 0).await.unwrap();
    let created = client
        .create_session(CreateSessionRequest {
            session_id: None,
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_w_covers_r"),
                    workspace_path: ws.clone(),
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
                "write then read external file",
            )),
        })
        .await
        .unwrap();

    let sess_id = SessionId::new(created.session.metadata.id);
    let act_id = created.spawned_activation_id.unwrap();

    let mut prompt_count = 0usize;
    while let Some(Ok(env)) = watch.next().await {
        if env.activation_id.as_ref() != Some(&act_id) {
            continue;
        }
        match env.event {
            SessionEvent::PermissionRequested { request } => {
                prompt_count += 1;
                assert!(
                    matches!(request.capability, CapabilityRequest::FileWrite { .. }),
                    "expected FileWrite permission request, got {:?}",
                    request.capability
                );
                let mut responses = BTreeMap::new();
                responses.insert(
                    request.id,
                    PermissionResolutionSpec {
                        decision: PermissionDecision::AllowSession,
                        override_path: None,
                        message: None,
                        responded_at: Utc::now(),
                    },
                );
                client
                    .patch_activation(
                        &act_id,
                        PatchActivationSpecRequest {
                            desired_phase: None,
                            interaction_responses: responses,
                        },
                    )
                    .await
                    .unwrap();
            }
            SessionEvent::ActivationCompleted { .. } => break,
            SessionEvent::ActivationFailed { error, .. } => panic!("activation failed: {error}"),
            _ => {}
        }
    }

    assert_eq!(
        prompt_count, 1,
        "FileWrite AllowSession must automatically cover subsequent FileRead with no second prompt"
    );

    let sess_after = client.get_session(&sess_id).await.unwrap().unwrap();
    assert!(
        sess_after.spec.permissions.file_read.is_none(),
        "FileWrite grant must NOT duplicate into session.spec.permissions.file_read: {:?}",
        sess_after.spec.permissions
    );
    assert!(sess_after
        .spec
        .permissions
        .file_write
        .as_ref()
        .and_then(|r| r.allow.as_ref())
        .is_some_and(|a| !a.is_empty()));

    let ctx = client.get_session_context(&sess_id).await.unwrap();
    let ctx_json = serde_json::to_string(&ctx.effective_items).unwrap();
    assert!(ctx_json.contains("hello_write_read"), "{ctx_json}");

    daemon_cancel.cancel();
    server_cancel.cancel();
}

#[tokio::test]
async fn test_dual_queue_mid_activation_tool_reenable_pending_fifo_and_sse() {
    let editor_wasm = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(
        "../../extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm",
    );
    if !editor_wasm.exists() {
        return;
    }

    let tmp = tempfile::tempdir().unwrap();
    let ws_path = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_path).unwrap();
    let ws_canon = std::fs::canonicalize(&ws_path).unwrap();

    let store = SqliteStore::open_in_memory().unwrap();
    let state = ApiServerState::new(store, 5_000);
    let server_cancel = CancellationToken::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = serve_tcp(listener, state, server_cancel.clone())
        .await
        .unwrap();
    let server_url = format!("http://{addr}");
    let client = RagentsClient::new(&server_url);

    struct DualQueueModel {
        client: RagentsClient,
        session_id: Arc<Mutex<Option<SessionId>>>,
        turn_tools: Arc<Mutex<Vec<(Vec<String>, String)>>>,
        call_idx: std::sync::atomic::AtomicUsize,
    }
    #[async_trait]
    impl ModelBackend for DualQueueModel {
        async fn create_response(
            &self,
            _endpoint: &ModelEndpointConfig,
            request: CreateResponseBody,
        ) -> Result<ResponseResource, CoreError> {
            let idx = self
                .call_idx
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let tool_names: Vec<String> = request
                .tools
                .as_deref()
                .unwrap_or(&[])
                .iter()
                .filter_map(|t| match t {
                    openresponses_rust::Tool::Function { name, .. } => Some(name.clone()),
                    _ => None,
                })
                .collect();
            let input_json = serde_json::to_string(&request.input).unwrap_or_default();
            self.turn_tools
                .lock()
                .unwrap()
                .push((tool_names.clone(), input_json.clone()));

            if idx == 0 {
                // Activation 1, Turn 1 (`write` disabled): enqueue 2 Pending (1 withdrawn) + 1 Realtime re-enabling `write`!
                let sess_id = self.session_id.lock().unwrap().clone().unwrap();
                let p_drop = self
                    .client
                    .enqueue_session_message(
                        &sess_id,
                        QueueKind::Pending,
                        EnqueueSessionMessageRequest::from_text("dropped pending task"),
                    )
                    .await
                    .unwrap();
                let _p_keep = self
                    .client
                    .enqueue_session_message(
                        &sess_id,
                        QueueKind::Pending,
                        EnqueueSessionMessageRequest::from_text("kept pending task"),
                    )
                    .await
                    .unwrap();
                self.client
                    .withdraw_session_queue_message(&sess_id, p_drop.message.id)
                    .await
                    .unwrap();
                let _rt = self
                    .client
                    .enqueue_session_message(
                        &sess_id,
                        QueueKind::Realtime,
                        EnqueueSessionMessageRequest {
                            content: vec![openresponses_rust::MessageContent::InputText {
                                text: "urgent unlock write".to_string(),
                            }],
                            tool_policy: QueueToolPolicy::with_enabled(["write".to_string()]),
                            metadata: BTreeMap::new(),
                            model_override: None,
                        },
                    )
                    .await
                    .unwrap();
                return Ok(make_openresponses_resource(
                    "resp_dq_1",
                    "gpt-4.1",
                    vec![Item::FunctionCall {
                        id: Some("fc_dq_1".into()),
                        call_id: "call_dq_1".into(),
                        name: "read".into(),
                        arguments: serde_json::json!({ "path": "missing.txt" }).to_string(),
                        status: None,
                    }],
                    None,
                ));
            }

            if idx == 1 {
                // Activation 1, Turn 2: `write` MUST now be re-enabled in request.tools!
                assert!(
                    tool_names.contains(&"write".to_string()),
                    "Turn 2 must dynamically re-enable write: {tool_names:?}"
                );
                return Ok(make_openresponses_resource(
                    "resp_dq_2",
                    "gpt-4.1",
                    vec![Item::FunctionCall {
                        id: Some("fc_dq_2".into()),
                        call_id: "call_dq_2".into(),
                        name: "write".into(),
                        arguments: serde_json::json!({
                            "path": "unlocked.txt",
                            "content": "ok_mid_turn"
                        })
                        .to_string(),
                        status: None,
                    }],
                    None,
                ));
            }

            Ok(make_openresponses_resource(
                &format!("resp_dq_{idx}"),
                "gpt-4.1",
                vec![Item::assistant_message(format!("done turn {idx}"))],
                None,
            ))
        }
    }

    let session_holder = Arc::new(Mutex::new(None));
    let turn_tools = Arc::new(Mutex::new(Vec::new()));
    let model = Arc::new(DualQueueModel {
        client: client.clone(),
        session_id: session_holder.clone(),
        turn_tools: turn_tools.clone(),
        call_idx: std::sync::atomic::AtomicUsize::new(0),
    });

    let mut cfg = make_daemon_cfg(
        "node_dual_q",
        &server_url,
        vec!["gpt-4.1"],
        tmp.path().join("node_state"),
    );
    cfg.executor_mode = ExecutorMode::InProcess;
    cfg.allowed_workspace_dirs.push(ws_canon.clone());
    let daemon = AgentDaemon::new(cfg).with_model_backend(model);
    let daemon_cancel = CancellationToken::new();
    daemon.start(daemon_cancel.clone()).await.unwrap();

    // Create idle session first, subscribe SSE, then enqueue initial Pending with `write` disabled
    install_test_cluster_wasm(
        &client,
        "file_editor",
        &editor_wasm,
        serde_json::json!({}),
        vec![],
        vec![],
    )
    .await;
    let created = client
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_dual_q")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_dual_q"),
                    workspace_path: ws_canon.clone(),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: None,
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: PermissionPolicyLayer {
                    file_write: Some(RuleSet {
                        allow: Some(vec![".".into()]),
                        deny: None,
                        default: None,
                    }),
                    ..Default::default()
                },
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: None,
        })
        .await
        .unwrap();
    let sess_id = SessionId::new(created.session.metadata.id);
    *session_holder.lock().unwrap() = Some(sess_id.clone());

    let mut watch = client.watch_events(Some(&sess_id), 0).await.unwrap();
    let enq1 = client
        .enqueue_session_message(
            &sess_id,
            QueueKind::Pending,
            EnqueueSessionMessageRequest {
                content: vec![openresponses_rust::MessageContent::InputText {
                    text: "start muted act 1".to_string(),
                }],
                tool_policy: QueueToolPolicy::with_disabled(["write".to_string()]),
                metadata: BTreeMap::new(),
                model_override: None,
            },
        )
        .await
        .unwrap();
    assert!(enq1.spawned_activation_id.is_some());

    let mut completed_count = 0usize;
    let mut saw_queue_sse = false;
    while let Some(Ok(env)) = watch.next().await {
        match env.event {
            SessionEvent::SessionQueueUpdated {
                realtime_count,
                pending_count,
            } => {
                if pending_count >= 1 || realtime_count >= 1 {
                    saw_queue_sse = true;
                }
            }
            SessionEvent::ActivationCompleted { .. } => {
                completed_count += 1;
                if completed_count == 2 {
                    break;
                }
            }
            SessionEvent::ActivationFailed { error, .. } => panic!("failed: {error}"),
            _ => {}
        }
    }

    assert!(saw_queue_sse, "expected SessionQueueUpdated SSE events");
    assert_eq!(
        std::fs::read_to_string(ws_canon.join("unlocked.txt")).unwrap(),
        "ok_mid_turn"
    );
    let recorded = turn_tools.lock().unwrap();
    assert!(
        !recorded[0].0.contains(&"write".to_string()),
        "Activation 1 Turn 1 must start without write: {:?}",
        recorded[0].0
    );
    assert!(
        recorded.last().unwrap().0.contains(&"write".to_string()),
        "Activation 2 (kept pending task) must NOT inherit Activation 1 disabled_tools: {:?}",
        recorded.last().unwrap().0
    );
    assert!(
        !recorded
            .iter()
            .any(|(_, inp)| inp.contains("dropped pending task")),
        "withdrawn pending task must never reach model"
    );

    let queues_after = client.list_session_queues(&sess_id).await.unwrap();
    assert!(queues_after.realtime.is_empty());
    assert!(queues_after.pending.is_empty());

    daemon_cancel.cancel();
    server_cancel.cancel();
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

#[tokio::test]
async fn permission_deny_with_optional_message_reaches_events_and_tools() {
    let manifest_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let perms_wasm = manifest_dir.join(
        "../../extensions/permissions/target/wasm32-wasip2/release/ragent_permissions_extension.wasm",
    );
    let file_editor_wasm = manifest_dir.join(
        "../../extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm",
    );
    if !perms_wasm.exists() || !file_editor_wasm.exists() {
        return;
    }

    struct InspectingBackend {
        script: Arc<Mutex<Vec<ResponseResource>>>,
        captured_outputs: Arc<Mutex<Vec<(String, String)>>>,
    }
    #[async_trait]
    impl ModelBackend for InspectingBackend {
        async fn create_response(
            &self,
            _endpoint: &ModelEndpointConfig,
            request: CreateResponseBody,
        ) -> Result<ResponseResource, CoreError> {
            if let Some(openresponses_rust::Input::Items(items)) = &request.input {
                let mut out = self.captured_outputs.lock().unwrap();
                for item in items {
                    if let Item::FunctionCallOutput {
                        call_id, output, ..
                    } = item
                    {
                        let text = serde_json::to_value(output)
                            .ok()
                            .and_then(|v| v.as_str().map(String::from))
                            .unwrap_or_default();
                        out.push((call_id.clone(), text));
                    }
                }
            }
            let mut guard = self.script.lock().unwrap();
            if guard.is_empty() {
                return Err(CoreError::ResponseFailed(
                    "no more scripted responses".into(),
                ));
            }
            Ok(guard.remove(0))
        }
    }

    let tmp = tempfile::tempdir().expect("tempdir");
    let ws_root = tmp.path().join("ws");
    let external_dir = tmp.path().join("other_session");
    std::fs::create_dir_all(&ws_root).unwrap();
    std::fs::create_dir_all(&external_dir).unwrap();
    let secret_file = external_dir.join("secret.txt");
    std::fs::write(&secret_file, "top-secret").unwrap();

    let store = SqliteStore::open_in_memory().expect("open store");
    let state = ApiServerState::new(store, 5_000);
    let server_cancel = CancellationToken::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = serve_tcp(listener, state, server_cancel.clone())
        .await
        .unwrap();
    let server_url = format!("http://{addr}");

    let script = Arc::new(Mutex::new(vec![
        // Turn 1: passive WASI FS permission trigger via read
        make_openresponses_resource(
            "resp_deny_1",
            "gpt-4.1",
            vec![Item::FunctionCall {
                id: Some("fc_read".into()),
                call_id: "call_read_denied".into(),
                name: "read".into(),
                arguments: serde_json::json!({
                    "path": secret_file.to_string_lossy(),
                })
                .to_string(),
                status: None,
            }],
            None,
        ),
        // Turn 2: explicit request_permission tool trigger
        make_openresponses_resource(
            "resp_deny_2",
            "gpt-4.1",
            vec![Item::FunctionCall {
                id: Some("fc_reqperm".into()),
                call_id: "call_reqperm_denied".into(),
                name: "request_permission".into(),
                arguments: serde_json::json!({
                    "capability": "file_read",
                    "target": external_dir.to_string_lossy(),
                    "reason": "Want to browse other session dir"
                })
                .to_string(),
                status: None,
            }],
            None,
        ),
        // Turn 3: final assistant response
        make_openresponses_resource(
            "resp_deny_3",
            "gpt-4.1",
            vec![Item::assistant_message("understood")],
            None,
        ),
    ]));
    let captured_outputs = Arc::new(Mutex::new(Vec::new()));

    let mut cfg = make_daemon_cfg(
        "node_deny_msg",
        &server_url,
        vec!["gpt-4.1"],
        tmp.path().join("daemon-tmp"),
    );
    cfg.allowed_workspace_dirs = vec![ws_root.clone()];

    let daemon_cancel = CancellationToken::new();
    let daemon = AgentDaemon::new(cfg).with_model_backend(Arc::new(InspectingBackend {
        script,
        captured_outputs: captured_outputs.clone(),
    }));
    daemon.start(daemon_cancel.clone()).await.unwrap();

    let client = RagentsClient::new(server_url);
    let mut watch = client.watch_events(None, 0).await.unwrap();

    install_test_cluster_wasm(
        &client,
        "permissions",
        &perms_wasm,
        serde_json::json!({}),
        vec![],
        vec![],
    )
    .await;
    install_test_cluster_wasm(
        &client,
        "file_editor",
        &file_editor_wasm,
        serde_json::json!({}),
        vec![],
        vec![],
    )
    .await;
    let created = client
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_deny_msg")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_deny_msg"),
                    workspace_path: ws_root.clone(),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: Some("System".into()),
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text("test deny msg")),
        })
        .await
        .unwrap();
    let sess_id = SessionId::new(created.session.metadata.id);
    let act_id = created.spawned_activation_id.unwrap();

    let mut step_idx = 0usize;
    let mut resolved_messages: Vec<Option<String>> = Vec::new();
    while let Some(Ok(env)) = watch.next().await {
        if env.session_id != sess_id {
            continue;
        }
        match env.event {
            SessionEvent::PermissionRequested { request } => {
                let msg = if step_idx == 0 {
                    Some("  请到房间共享目录读取素材，不要访问别人的私有目录  ".to_string())
                } else {
                    Some("   ".to_string())
                };
                step_idx += 1;
                client
                    .respond_permission_with_options(
                        &act_id,
                        request.id,
                        PermissionDecision::Deny,
                        None,
                        msg,
                    )
                    .await
                    .unwrap();
            }
            SessionEvent::PermissionResolved { message, .. } => {
                resolved_messages.push(message);
            }
            SessionEvent::ActivationCompleted { .. } => break,
            SessionEvent::ActivationFailed { error, .. } => panic!("activation failed: {error}"),
            _ => {}
        }
    }

    assert_eq!(
        resolved_messages,
        vec![
            Some("请到房间共享目录读取素材，不要访问别人的私有目录".to_string()),
            None
        ]
    );

    let outputs = captured_outputs.lock().unwrap().clone();
    let read_out = outputs
        .iter()
        .find(|(id, _)| id == "call_read_denied")
        .map(|(_, text)| text.clone())
        .expect("read output captured");
    assert!(
        read_out.contains("请到房间共享目录读取素材，不要访问别人的私有目录"),
        "expected WASI read denial output to include user message, got: {read_out}"
    );
    assert!(
        read_out.contains("[PERMISSION_DENIED]"),
        "expected WASI read denial output to include [PERMISSION_DENIED], got: {read_out}"
    );

    let reqperm_out = outputs
        .iter()
        .find(|(id, _)| id == "call_reqperm_denied")
        .map(|(_, text)| text.clone())
        .expect("request_permission output captured");
    assert!(
        reqperm_out.contains("Denied by user interaction"),
        "expected request_permission denial output, got: {reqperm_out}"
    );
    assert!(
        reqperm_out.contains("follow any user suggestion/question above"),
        "expected updated guidance text, got: {reqperm_out}"
    );

    daemon_cancel.cancel();
    server_cancel.cancel();
}

#[tokio::test]
async fn test_recent_three_ancestor_session_tmp_dirs_e2e() {
    let file_editor_wasm = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm");
    if !file_editor_wasm.exists() {
        return;
    }

    struct AncInspectingBackend {
        script: Arc<Mutex<Vec<ResponseResource>>>,
        captured_outputs: Arc<Mutex<Vec<(String, String)>>>,
    }
    #[async_trait]
    impl ModelBackend for AncInspectingBackend {
        async fn create_response(
            &self,
            _endpoint: &ModelEndpointConfig,
            request: CreateResponseBody,
        ) -> Result<ResponseResource, CoreError> {
            if let Some(openresponses_rust::Input::Items(items)) = &request.input {
                let mut out = self.captured_outputs.lock().unwrap();
                for item in items {
                    if let Item::FunctionCallOutput {
                        call_id, output, ..
                    } = item
                    {
                        let text = serde_json::to_value(output)
                            .ok()
                            .and_then(|v| v.as_str().map(String::from))
                            .unwrap_or_default();
                        out.push((call_id.clone(), text));
                    }
                }
            }
            let mut guard = self.script.lock().unwrap();
            if guard.is_empty() {
                return Err(CoreError::ResponseFailed(
                    "no more scripted responses".into(),
                ));
            }
            Ok(guard.remove(0))
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let ws_root = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_root).unwrap();
    let daemon_tmp_root = tmp.path().join("daemon-tmp");

    // Pre-populate 4 ancestor session tmp dirs (s0 oldest .. s3 newest)
    let anc_ids = [
        "sess_anc_hist_0",
        "sess_anc_hist_1",
        "sess_anc_hist_2",
        "sess_anc_hist_3",
    ];
    for (idx, sid) in anc_ids.iter().enumerate() {
        let dir = daemon_tmp_root.join("sessions").join(sid).join("tmp");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("note.txt"), format!("from_{sid}_{idx}")).unwrap();
    }

    let store = SqliteStore::open_in_memory().expect("open store");
    store
        .register_node(
            NodeId::new("node_anc_e2e"),
            "node_anc_e2e.local".to_string(),
            "macos".to_string(),
            "aarch64".to_string(),
            BTreeMap::new(),
            vec!["gpt-4.1".to_string()],
            Some("gpt-4.1".to_string()),
            vec![],
            4,
            30_000,
        )
        .unwrap();
    let state = ApiServerState::new(store.clone(), 5_000);
    let server_cancel = CancellationToken::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = serve_tcp(listener, state, server_cancel.clone())
        .await
        .unwrap();
    let server_url = format!("http://{addr}");
    let client = RagentsClient::new(server_url.clone());

    install_test_cluster_wasm(
        &client,
        "file_editor",
        &file_editor_wasm,
        serde_json::json!({}),
        vec![],
        vec![],
    )
    .await;
    let mk_spec = |sources: Vec<SessionSource>| SessionSpec {
        scheduling: SchedulingMode::Pinned {
            node_id: NodeId::new("node_anc_e2e"),
            workspace_path: ws_root.clone(),
        },
        sources,
        producer: None,
        desired_phase: DesiredSessionPhase::Open,
        system_prompt: Some("System".into()),
        model: Some(ModelRequestSpec::new("gpt-4.1")),
        extensions: vec![],
        permissions: PermissionPolicyLayer::default(),
        extra_tmp_dirs: vec![],
        tolerations: vec![],
        local_dev_extensions: vec![],
    };

    for (idx, sid) in anc_ids.iter().enumerate() {
        let sources = if idx == 0 {
            vec![]
        } else {
            vec![SessionSource {
                kind: SessionSourceKind::ContinuedFrom,
                session_id: SessionId::new(anc_ids[idx - 1]),
                from_context_pos: ContextPos::new(0),
                through_context_pos: ContextPos::new(0),
            }]
        };
        let (created_anc, anc_dispatches) = store
            .create_session(CreateSessionRequest {
                session_id: Some(SessionId::new(*sid)),
                labels: BTreeMap::new(),
                spec: mk_spec(sources),
                initial_message: Some(EnqueueSessionMessageRequest::from_text("seed ancestor")),
            })
            .unwrap();
        let anc_act = created_anc.spawned_activation_id.unwrap();
        let anc_epoch = anc_dispatches[0].lease_epoch;
        store
            .complete_activation(
                &SessionId::new(*sid),
                &anc_act,
                anc_epoch,
                None,
                ActivationTerminalOutcome::Succeeded { usage: None },
            )
            .unwrap();
        store
            .patch_session(
                &SessionId::new(*sid),
                PatchSessionSpecRequest {
                    desired_phase: Some(DesiredSessionPhase::Closed),
                    ..Default::default()
                },
            )
            .unwrap();
    }

    let file_s3 = daemon_tmp_root.join("sessions/sess_anc_hist_3/tmp/note.txt");
    let file_s2 = daemon_tmp_root.join("sessions/sess_anc_hist_2/tmp/note.txt");
    let file_s1 = daemon_tmp_root.join("sessions/sess_anc_hist_1/tmp/note.txt");
    let file_s0 = daemon_tmp_root.join("sessions/sess_anc_hist_0/tmp/note.txt");

    // Current session s4 reads s3, s2, s1 (allowed automatically) and s0 (4th oldest -> triggers Ask -> Deny)
    let script = Arc::new(Mutex::new(vec![
        make_openresponses_resource(
            "resp_anc_1",
            "gpt-4.1",
            vec![
                Item::FunctionCall {
                    id: Some("fc_s3".into()),
                    call_id: "call_read_s3".into(),
                    name: "read".into(),
                    arguments: serde_json::json!({ "path": file_s3.to_string_lossy() }).to_string(),
                    status: None,
                },
                Item::FunctionCall {
                    id: Some("fc_s2".into()),
                    call_id: "call_read_s2".into(),
                    name: "read".into(),
                    arguments: serde_json::json!({ "path": file_s2.to_string_lossy() }).to_string(),
                    status: None,
                },
                Item::FunctionCall {
                    id: Some("fc_s1".into()),
                    call_id: "call_read_s1".into(),
                    name: "read".into(),
                    arguments: serde_json::json!({ "path": file_s1.to_string_lossy() }).to_string(),
                    status: None,
                },
                Item::FunctionCall {
                    id: Some("fc_s0".into()),
                    call_id: "call_read_s0".into(),
                    name: "read".into(),
                    arguments: serde_json::json!({ "path": file_s0.to_string_lossy() }).to_string(),
                    status: None,
                },
            ],
            None,
        ),
        make_openresponses_resource(
            "resp_anc_2",
            "gpt-4.1",
            vec![Item::assistant_message("done")],
            None,
        ),
    ]));
    let captured_outputs = Arc::new(Mutex::new(Vec::new()));

    let mut cfg = make_daemon_cfg(
        "node_anc_e2e",
        &server_url,
        vec!["gpt-4.1"],
        daemon_tmp_root,
    );
    cfg.allowed_workspace_dirs = vec![ws_root.clone()];

    let daemon_cancel = CancellationToken::new();
    let daemon = AgentDaemon::new(cfg).with_model_backend(Arc::new(AncInspectingBackend {
        script,
        captured_outputs: captured_outputs.clone(),
    }));
    daemon.start(daemon_cancel.clone()).await.unwrap();

    let mut watch = client.watch_events(None, 0).await.unwrap();
    let created = client
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_anc_curr_4")),
            labels: BTreeMap::new(),
            spec: mk_spec(vec![SessionSource {
                kind: SessionSourceKind::ContinuedFrom,
                session_id: SessionId::new("sess_anc_hist_3"),
                from_context_pos: ContextPos::new(0),
                through_context_pos: ContextPos::new(0),
            }]),
            initial_message: Some(EnqueueSessionMessageRequest::from_text(
                "read historical tmps",
            )),
        })
        .await
        .unwrap();
    let sess_id = SessionId::new(created.session.metadata.id);
    let act_id = created.spawned_activation_id.unwrap();

    let mut asked_paths = Vec::new();
    while let Some(Ok(env)) = watch.next().await {
        if env.session_id != sess_id {
            continue;
        }
        match env.event {
            SessionEvent::PermissionRequested { request } => {
                asked_paths.push(
                    request
                        .original_path
                        .unwrap_or_else(|| request.capability.path().unwrap().to_path_buf()),
                );
                client
                    .respond_permission_with_options(
                        &act_id,
                        request.id,
                        PermissionDecision::Deny,
                        None,
                        Some("only recent 3 allowed".to_string()),
                    )
                    .await
                    .unwrap();
            }
            SessionEvent::ActivationCompleted { .. } => break,
            SessionEvent::ActivationFailed { error, .. } => panic!("activation failed: {error}"),
            _ => {}
        }
    }

    assert_eq!(
        asked_paths,
        vec![file_s0],
        "only 4th oldest session tmp should trigger Ask"
    );
    let outs = captured_outputs.lock().unwrap().clone();
    assert!(outs
        .iter()
        .any(|(c, t)| c == "call_read_s3" && t.contains("from_sess_anc_hist_3_3")));
    assert!(outs
        .iter()
        .any(|(c, t)| c == "call_read_s2" && t.contains("from_sess_anc_hist_2_2")));
    assert!(outs
        .iter()
        .any(|(c, t)| c == "call_read_s1" && t.contains("from_sess_anc_hist_1_1")));
    assert!(outs
        .iter()
        .any(|(c, t)| c == "call_read_s0" && t.contains("[PERMISSION_DENIED]")));

    daemon_cancel.cancel();
    server_cancel.cancel();
}

#[tokio::test]
async fn test_deny_on_ask_prevents_interactive_wait() {
    let tmp = tempfile::tempdir().unwrap();
    let ws_root = tmp.path().join("ws");
    let outside_dir = tmp.path().join("outside");
    let outside_file = outside_dir.join("secret.txt");
    std::fs::create_dir_all(&ws_root).unwrap();
    std::fs::create_dir_all(&outside_dir).unwrap();
    std::fs::write(&outside_file, "should not be readable").unwrap();

    let daemon_tmp_root = tmp.path().join("daemon_tmp");
    let file_editor_wasm = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm");
    if !file_editor_wasm.exists() {
        return;
    }

    let store = SqliteStore::open_in_memory().unwrap();
    let state = ApiServerState::new(store.clone(), 5_000);
    let server_cancel = CancellationToken::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = serve_tcp(listener, state, server_cancel.clone())
        .await
        .unwrap();
    let server_url = format!("http://{addr}");
    let client = RagentsClient::new(server_url.clone());

    struct DenyOnAskBackend {
        step: Arc<Mutex<usize>>,
        outside_file: std::path::PathBuf,
        captured: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl ModelBackend for DenyOnAskBackend {
        async fn create_response(
            &self,
            _endpoint: &ModelEndpointConfig,
            request: CreateResponseBody,
        ) -> Result<ResponseResource, CoreError> {
            let mut guard = self.step.lock().unwrap();
            let cur = *guard;
            *guard += 1;
            if cur == 0 {
                Ok(make_openresponses_resource(
                    "resp_doa_1",
                    "gpt-4.1",
                    vec![Item::FunctionCall {
                        id: Some("fc_doa".into()),
                        call_id: "call_doa".into(),
                        name: "read".into(),
                        arguments: serde_json::json!({
                            "path": self.outside_file.to_string_lossy()
                        })
                        .to_string(),
                        status: None,
                    }],
                    None,
                ))
            } else {
                if let Some(openresponses_rust::Input::Items(items)) = &request.input {
                    for it in items {
                        if let Item::FunctionCallOutput {
                            output: openresponses_rust::FunctionOutput::Text(t),
                            ..
                        } = it
                        {
                            self.captured.lock().unwrap().push(t.clone());
                        }
                    }
                }
                Ok(make_openresponses_resource(
                    "resp_doa_2",
                    "gpt-4.1",
                    vec![Item::assistant_message("handled deny_on_ask")],
                    None,
                ))
            }
        }
    }

    let captured = Arc::new(Mutex::new(Vec::new()));
    let mut cfg = make_daemon_cfg("node_doa", &server_url, vec!["gpt-4.1"], daemon_tmp_root);
    cfg.allowed_workspace_dirs = vec![ws_root.clone()];

    let daemon_cancel = CancellationToken::new();
    let daemon = AgentDaemon::new(cfg).with_model_backend(Arc::new(DenyOnAskBackend {
        step: Arc::new(Mutex::new(0)),
        outside_file,
        captured: captured.clone(),
    }));
    daemon.start(daemon_cancel.clone()).await.unwrap();

    let mut watch = client.watch_events(None, 0).await.unwrap();
    install_test_cluster_wasm(
        &client,
        "file_editor",
        &file_editor_wasm,
        serde_json::json!({}),
        vec![],
        vec![],
    )
    .await;
    let created = client
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_doa")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_doa"),
                    workspace_path: ws_root,
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: None,
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: PermissionPolicyLayer {
                    deny_on_ask: Some(true),
                    ..Default::default()
                },
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text(
                "try reading outside",
            )),
        })
        .await
        .unwrap();
    let sess_id = SessionId::new(created.session.metadata.id);

    let mut permission_requested_count = 0usize;
    while let Some(Ok(env)) = watch.next().await {
        if env.session_id != sess_id {
            continue;
        }
        match env.event {
            SessionEvent::PermissionRequested { .. } => permission_requested_count += 1,
            SessionEvent::ActivationCompleted { .. } => break,
            SessionEvent::ActivationFailed { error, .. } => panic!("unexpected failure: {error}"),
            _ => {}
        }
    }

    assert_eq!(permission_requested_count, 0);
    let tool_outs = captured.lock().unwrap().clone();
    assert!(
        tool_outs
            .iter()
            .any(|t| t.contains("deny_on_ask=true") || t.contains("[PERMISSION_DENIED]")),
        "expected non-interactive denial, got {tool_outs:?}"
    );

    daemon_cancel.cancel();
    server_cancel.cancel();
}

#[test]
fn test_parallel_profile_isolates_extensions_dir_and_config_dir() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("profiles");
    let prof = root.join("exp-iso");
    std::fs::create_dir_all(&prof).unwrap();
    std::fs::write(
        prof.join("daemon.toml"),
        r#"
node_id = "exp-iso-node"
extensions_dir = "../../escape-attempt"

[[taints]]
key = "ragents.io/parallel"
value = "exp-iso"
effect = "no_schedule"
"#,
    )
    .unwrap();

    let mut main_cfg = make_daemon_cfg(
        "main-iso",
        "http://127.0.0.1:8080",
        vec!["gpt-4.1"],
        tmp.path().join("main-tmp"),
    );
    main_cfg.parallel.enabled = true;
    main_cfg.parallel.trusted_roots = vec![root.clone()];

    let err = crate::supervisor::prepare_effective_profile_config(
        &main_cfg,
        "exp-iso",
        &std::fs::canonicalize(&prof).unwrap(),
        &[],
    )
    .unwrap_err();
    assert!(
        err.contains("must stay isolated inside profile directory"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn test_parallel_supervisor_security_ceiling_and_lifecycle() {
    let tmp = tempfile::tempdir().unwrap();
    let trusted_root = tmp.path().join("parallel_root");
    let untrusted_dir = tmp.path().join("untrusted");
    let prof_ok = trusted_root.join("exp-1");
    let prof_bad_node = trusted_root.join("bad-node");
    let prof_bad_taint = trusted_root.join("bad-taint");
    let prof_bad_ws = trusted_root.join("bad-ws");
    std::fs::create_dir_all(&prof_ok).unwrap();
    std::fs::create_dir_all(&prof_bad_node).unwrap();
    std::fs::create_dir_all(&prof_bad_taint).unwrap();
    std::fs::create_dir_all(&prof_bad_ws).unwrap();
    std::fs::create_dir_all(&untrusted_dir).unwrap();

    // Short socket path inside /tmp to avoid macOS 104-byte sun_path limit
    let sock_path = std::path::PathBuf::from(format!(
        "/tmp/ragents-test-sup-{}.sock",
        uuid::Uuid::now_v7()
    ));

    let mut main_cfg = make_daemon_cfg(
        "main-node-01",
        "https://apiserver.example.test",
        vec!["gpt-4.1"],
        tmp.path().join("main_tmp"),
    );
    main_cfg.auth_token = Some("main-secret-token".to_string());
    main_cfg.parallel = ParallelDaemonConfig {
        enabled: true,
        trusted_roots: vec![trusted_root.clone()],
        max_daemons: 2,
        control_socket: Some(sock_path.clone()),
        security: ParallelSecurityCeiling {
            require_distinct_node_id: true,
            require_taint: true,
            protect_main_config_dir: true,
            max_concurrent_runners_limit: Some(2),
            allowed_workspace_roots: vec![trusted_root.clone()],
            enforced_file_read_deny: vec!["/etc/shadow".to_string()],
            enforced_file_write_deny: vec![],
            enforced_command_work_dir_deny: vec![],
            enforced_http_hosts_deny: vec!["metadata.google.internal".to_string()],
            enforce_deny_on_ask: Some(true),
        },
        inherit_env: vec![],
        env: BTreeMap::from([("CUSTOM_PARALLEL_TAG".to_string(), "v1".to_string())]),
        isolate_home: true,
        preserve_toolchain_env: true,
        inherit_apiserver_auth: true,
        autostart_profiles: vec![],
    };

    // Valid profile
    std::fs::write(
        prof_ok.join("daemon.toml"),
        r#"
node_id = "exp-node-1"
max_concurrent_runners = 10
allowed_workspace_dirs = ["workspaces"]

[[taints]]
key = "ragents.io/parallel"
value = "exp-1"
effect = "no_schedule"
"#,
    )
    .unwrap();

    // Invalid profiles (same node_id, missing taint, workspace outside allowed_workspace_roots, untrusted root)
    std::fs::write(
        prof_bad_node.join("daemon.toml"),
        "node_id = \"main-node-01\"\n[[taints]]\nkey = \"k\"\neffect = \"no_schedule\"\n",
    )
    .unwrap();
    std::fs::write(
        prof_bad_taint.join("daemon.toml"),
        "node_id = \"exp-bad-taint\"\n",
    )
    .unwrap();
    std::fs::write(
        prof_bad_ws.join("daemon.toml"),
        "node_id = \"exp-bad-ws\"\nallowed_workspace_dirs = [\"/var/data/outside\"]\n[[taints]]\nkey = \"k\"\neffect = \"no_schedule\"\n",
    )
    .unwrap();
    std::fs::write(
        untrusted_dir.join("daemon.toml"),
        "node_id = \"exp-untrusted\"\n[[taints]]\nkey = \"k\"\neffect = \"no_schedule\"\n",
    )
    .unwrap();

    let prepared = crate::supervisor::prepare_effective_profile_config(
        &main_cfg,
        "exp-1",
        &std::fs::canonicalize(&prof_ok).unwrap(),
        &[],
    )
    .unwrap();
    assert_eq!(prepared.effective_config.max_concurrent_runners, 2);
    assert_eq!(
        prepared.effective_config.extensions_dir,
        std::fs::canonicalize(&prof_ok).unwrap().join("extensions")
    );
    assert_eq!(
        prepared.effective_config.server_url,
        "https://apiserver.example.test"
    );
    assert_eq!(
        prepared.effective_config.auth_token.as_deref(),
        Some("main-secret-token")
    );
    assert_eq!(
        prepared.effective_config.default_permissions.deny_on_ask,
        Some(true)
    );
    assert!(prepared
        .effective_config
        .default_permissions
        .file_read
        .as_ref()
        .and_then(|r| r.deny.as_ref())
        .is_some_and(|d| d.iter().any(|x| x == "/etc/shadow")));
    assert_eq!(
        prepared.env_map.get("HOME").map(String::as_str),
        Some(
            std::fs::canonicalize(&prof_ok)
                .unwrap()
                .join("home")
                .to_string_lossy()
                .as_ref()
        )
    );
    assert_eq!(
        prepared
            .env_map
            .get("CUSTOM_PARALLEL_TAG")
            .map(String::as_str),
        Some("v1")
    );
    assert!(!prepared.env_map.contains_key("RAGENTS_AUTH_TOKEN"));

    // Verify untrusted & security-violating profiles are rejected
    assert!(crate::supervisor::resolve_trusted_profile_dir(
        &main_cfg,
        &untrusted_dir.to_string_lossy()
    )
    .is_err());
    assert!(crate::supervisor::prepare_effective_profile_config(
        &main_cfg,
        "bad-node",
        &std::fs::canonicalize(&prof_bad_node).unwrap(),
        &[]
    )
    .is_err());
    assert!(crate::supervisor::prepare_effective_profile_config(
        &main_cfg,
        "bad-taint",
        &std::fs::canonicalize(&prof_bad_taint).unwrap(),
        &[]
    )
    .is_err());
    assert!(crate::supervisor::prepare_effective_profile_config(
        &main_cfg,
        "bad-ws",
        &std::fs::canonicalize(&prof_bad_ws).unwrap(),
        &[]
    )
    .is_err());

    // Live UDS supervisor start + list + stop with a tiny mock script
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mock_bin = tmp.path().join("mock-ragents");
        let dump_file = tmp.path().join("child_env.txt");
        std::fs::write(
            &mock_bin,
            format!(
                "#!/bin/sh\nenv > \"{}\"\necho \"args=$*\"\ntrap 'exit 0' TERM INT\nwhile true; do sleep 1; done\n",
                dump_file.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&mock_bin, std::fs::Permissions::from_mode(0o755)).unwrap();

        let sup_cancel = CancellationToken::new();
        let _sup = crate::supervisor::ParallelSupervisor::start_with_binary(
            main_cfg,
            mock_bin,
            sup_cancel.clone(),
        )
        .await
        .unwrap();

        let start_resp = crate::supervisor::send_supervisor_request(
            &sock_path,
            &crate::supervisor::SupervisorRequest::Start {
                profile: "exp-1".to_string(),
            },
        )
        .await
        .unwrap();
        assert!(start_resp.ok, "start failed: {:?}", start_resp.error);
        assert_eq!(
            start_resp.profiles[0].state,
            crate::supervisor::ParallelRunState::Running
        );

        let mut dumped = None;
        for _ in 0..60 {
            if let Ok(text) = std::fs::read_to_string(&dump_file) {
                if !text.is_empty() {
                    dumped = Some(text);
                    break;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        let log_contents = std::fs::read_to_string(&prepared.log_path).unwrap_or_default();
        let dumped =
            dumped.unwrap_or_else(|| panic!("dump_file missing; daemon.log:\n{log_contents}"));
        assert!(dumped.contains("RAGENTS_DAEMON_MANAGED_PROFILE=exp-1"));
        assert!(dumped.contains("CUSTOM_PARALLEL_TAG=v1"));
        assert!(!dumped.contains("RAGENTS_AUTH_TOKEN="));

        let stop_resp = crate::supervisor::send_supervisor_request(
            &sock_path,
            &crate::supervisor::SupervisorRequest::Stop {
                profile: "exp-1".to_string(),
            },
        )
        .await
        .unwrap();
        assert!(stop_resp.ok, "stop failed: {:?}", stop_resp.error);
        assert_eq!(
            stop_resp.profiles[0].state,
            crate::supervisor::ParallelRunState::Exited
        );
        assert!(!prepared.effective_config_path.exists());

        sup_cancel.cancel();
        let _ = std::fs::remove_file(&sock_path);
    }
}

#[test]
fn test_parallel_profile_toml_serialization_without_explicit_config_tables() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("profiles");
    let prof = root.join("exp-toml");
    std::fs::create_dir_all(&prof).unwrap();

    // Fresh default profile config serialized to TOML must not emit `extensions = []` / `interceptors = []`
    let mut scaffold = make_daemon_cfg(
        "main-exp-toml",
        "http://127.0.0.1:8080",
        vec![],
        prof.join("tmp"),
    );
    scaffold.models.clear();
    scaffold.extensions_dir = default_extensions_dir();
    scaffold.taints.push(Taint::new(
        "ragents.io/parallel",
        Some("exp-toml".to_string()),
        TaintEffect::NoSchedule,
    ));
    let rendered = toml::to_string_pretty(&scaffold).unwrap();
    assert!(
        !rendered.contains("[[extensions]]"),
        "rendered:\n{rendered}"
    );
    assert!(
        !rendered.contains("[[interceptors]]"),
        "rendered:\n{rendered}"
    );
    assert!(!rendered.contains("[parallel]"), "rendered:\n{rendered}");
    std::fs::write(prof.join("daemon.toml"), &rendered).unwrap();

    let mut main_cfg = make_daemon_cfg(
        "main-node-01",
        "https://apiserver.example.test",
        vec![],
        tmp.path().join("main-tmp"),
    );
    main_cfg.parallel.enabled = true;
    main_cfg.parallel.trusted_roots = vec![root.clone()];

    let prepared = crate::supervisor::prepare_effective_profile_config(
        &main_cfg,
        "exp-toml",
        &std::fs::canonicalize(&prof).unwrap(),
        &[],
    )
    .unwrap();
    let effective_toml = toml::to_string_pretty(&prepared.effective_config).unwrap();
    let reparsed: DaemonConfig = toml::from_str(&effective_toml).unwrap();
    assert_eq!(reparsed.max_cached_extension_versions, 3);
    assert_eq!(
        reparsed.extensions_dir,
        std::fs::canonicalize(&prof).unwrap().join("extensions")
    );
}

#[tokio::test]
async fn test_cross_activation_usage_anchor_and_image_compaction_rollover() {
    let manifest_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let compaction_wasm = manifest_dir.join(
        "../../extensions/compaction/target/wasm32-wasip2/release/ragent_compaction_extension.wasm",
    );
    if !compaction_wasm.exists() {
        return;
    }

    let store = SqliteStore::open_in_memory().unwrap();
    let state = ApiServerState::new(store, 5_000);
    let s_cancel = CancellationToken::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = serve_tcp(listener, state, s_cancel.clone()).await.unwrap();
    let server_url = format!("http://{addr}");
    let client = RagentsClient::new(server_url.clone());

    struct AnchorCompactionBackend {
        step: Mutex<usize>,
    }
    #[async_trait]
    impl ModelBackend for AnchorCompactionBackend {
        async fn create_response(
            &self,
            _endpoint: &ModelEndpointConfig,
            request: CreateResponseBody,
        ) -> Result<ResponseResource, CoreError> {
            let input_json = serde_json::to_string(&request.input).unwrap_or_default();
            if request
                .instructions
                .as_deref()
                .unwrap_or_default()
                .contains("context summarization assistant")
            {
                assert!(
                    input_json.contains("[1 image attachment(s)]"),
                    "compaction summary prompt must reflect historical image attachment: {input_json}"
                );
                return Ok(make_openresponses_resource(
                    "resp_anchor_sum",
                    "gpt-4.1",
                    vec![Item::assistant_message(
                        "## Goal\nContinue after anchored image turn.",
                    )],
                    None,
                ));
            }

            let cur = {
                let mut g = self.step.lock().unwrap();
                *g += 1;
                *g
            };
            match cur {
                1 => Ok(make_openresponses_resource(
                    "resp_anchor_1",
                    "gpt-4.1",
                    vec![Item::assistant_message("ok1")],
                    // Input was tiny locally, but API billed 390 input_tokens (< 400 trigger)
                    Some(openresponses_rust::Usage {
                        input_tokens: 390,
                        output_tokens: 10,
                        total_tokens: 400,
                        input_tokens_details: openresponses_rust::InputTokensDetails {
                            cached_tokens: 0,
                        },
                        output_tokens_details: openresponses_rust::OutputTokensDetails {
                            reasoning_tokens: 0,
                        },
                    }),
                )),
                _ => {
                    assert!(
                        input_json.contains("[Compaction Summary]"),
                        "Activation 2 must compact immediately using SessionUsageAnchor before model turn: {input_json}"
                    );
                    Ok(make_openresponses_resource(
                        "resp_anchor_2",
                        "gpt-4.1",
                        vec![Item::assistant_message(
                            "Continued after anchored compaction.",
                        )],
                        None,
                    ))
                }
            }
        }
    }

    let tmp = tempfile::Builder::new()
        .prefix("ragents-anchor-compact-")
        .tempdir_in("/tmp")
        .unwrap();
    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();

    let mut cfg = DaemonConfig::default_local("node_anchor_compact", &server_url);
    cfg.temp_root_dir = tmp.path().join("tmp");
    cfg.extensions_dir = tmp.path().join("extensions");
    install_test_cluster_wasm(
        &client,
        "compaction",
        &compaction_wasm,
        serde_json::json!({
            "enabled": true,
            "trigger_tokens": 400,
            "keep_recent_tokens": 20
        }),
        vec![],
        vec![],
    )
    .await;

    let daemon = AgentDaemon::new(cfg).with_model_backend(Arc::new(AnchorCompactionBackend {
        step: Mutex::new(0),
    }));
    let d_cancel = CancellationToken::new();
    daemon.start(d_cancel.clone()).await.unwrap();

    let mut watch = client.watch_events(None, 0).await.unwrap();
    let img_url = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==";
    let created = client
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_anchor_0")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_anchor_compact"),
                    workspace_path: ws_dir,
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: Some("Helper".into()),
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest {
                content: vec![
                    openresponses_rust::MessageContent::InputText { text: "hi".into() },
                    openresponses_rust::MessageContent::InputImage {
                        image_url: Some(img_url.into()),
                        detail: openresponses_rust::ImageDetail::Auto,
                    },
                ],
                tool_policy: QueueToolPolicy::default(),
                metadata: BTreeMap::new(),
                model_override: None,
            }),
        })
        .await
        .unwrap();
    let sess_1_id = SessionId::new(created.session.metadata.id);
    let act_1_id = created.spawned_activation_id.unwrap();

    while let Some(Ok(env)) = watch.next().await {
        if env.activation_id.as_ref() == Some(&act_1_id)
            && matches!(env.event, SessionEvent::ActivationCompleted { .. })
        {
            break;
        }
    }

    // Activation 2 adds a short user prompt (>20 tokens): 390 anchored + ~28 trailing >= 400 triggers compaction BEFORE calling model!
    let _enq2 = client
        .enqueue_session_message(
            &sess_1_id,
            QueueKind::Pending,
            EnqueueSessionMessageRequest::from_text(
                "Please follow up with a concise summary of the current task and next steps for our test.",
            ),
        )
        .await
        .unwrap();

    let mut cont_act_id: Option<ActivationId> = None;
    let mut compacted = false;
    while let Some(Ok(env)) = watch.next().await {
        if let SessionEvent::SessionCompacted {
            ref continued_activation_id,
            ..
        } = env.event
        {
            compacted = true;
            cont_act_id = Some(continued_activation_id.clone());
        }
        if let Some(ref target_act) = cont_act_id {
            if env.activation_id.as_ref() == Some(target_act)
                && matches!(env.event, SessionEvent::ActivationCompleted { .. })
            {
                break;
            }
        }
    }
    assert!(
        compacted,
        "Activation 2 must trigger anchored compaction immediately"
    );

    d_cancel.cancel();
    s_cancel.cancel();
}

#[tokio::test]
async fn test_daemon_fetches_context_with_daemon_only_token_scope() {
    use ragents_apiserver::{ApiServerExtensions, AuthnPlugin};

    struct IsolatedScopeAuthn;
    #[async_trait]
    impl AuthnPlugin for IsolatedScopeAuthn {
        fn id(&self) -> &str {
            "isolated-scope-authn"
        }

        async fn authenticate(&self, req: &AuthnRequest) -> Result<AuthnResponse, String> {
            let tok = req
                .headers
                .get("authorization")
                .and_then(|v| v.strip_prefix("Bearer "))
                .map(str::trim);
            match (req.scope, tok) {
                (AuthScope::ClientHttp, Some("client-token")) => Ok(AuthnResponse::Authenticated {
                    principal: Principal {
                        kind: PrincipalKind::ClientUser,
                        subject: "ui".into(),
                        tenant_id: "default".into(),
                        roles: vec!["admin".into()],
                        claims: BTreeMap::new(),
                    },
                }),
                (AuthScope::DaemonTunnel, Some("daemon-token")) => {
                    Ok(AuthnResponse::Authenticated {
                        principal: Principal {
                            kind: PrincipalKind::DaemonNode,
                            subject: "node".into(),
                            tenant_id: "default".into(),
                            roles: vec!["admin".into()],
                            claims: BTreeMap::new(),
                        },
                    })
                }
                _ => Ok(AuthnResponse::Unauthenticated {
                    message: "unauthorized".into(),
                }),
            }
        }
    }

    let store = SqliteStore::open_in_memory().unwrap();
    let mut exts = ApiServerExtensions::new();
    exts.add_authn(Arc::new(IsolatedScopeAuthn));
    let state = ApiServerState::new(store, 5_000).with_extensions(exts);
    let s_cancel = CancellationToken::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = serve_tcp(listener, state, s_cancel.clone()).await.unwrap();
    let server_url = format!("http://{addr}");

    let tmp = tempfile::Builder::new()
        .prefix("ragents-daemon-scope-")
        .tempdir_in("/tmp")
        .unwrap();
    let ws_dir = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_dir).unwrap();

    let mut cfg = DaemonConfig::default_local("node_daemon_scope", &server_url);
    cfg.auth_token = Some("daemon-token".to_string());
    cfg.temp_root_dir = tmp.path().join("tmp");

    struct ScopeCheckBackend {
        seen_inputs: Mutex<Vec<String>>,
    }
    #[async_trait]
    impl ModelBackend for ScopeCheckBackend {
        async fn create_response(
            &self,
            _endpoint: &ModelEndpointConfig,
            request: CreateResponseBody,
        ) -> Result<ResponseResource, CoreError> {
            self.seen_inputs
                .lock()
                .unwrap()
                .push(serde_json::to_string(&request.input).unwrap_or_default());
            Ok(make_openresponses_resource(
                "resp_scope_1",
                "gpt-4.1",
                vec![Item::assistant_message("Daemon-only token succeeded!")],
                None,
            ))
        }
    }

    let backend = Arc::new(ScopeCheckBackend {
        seen_inputs: Mutex::new(vec![]),
    });
    let daemon = AgentDaemon::new(cfg).with_model_backend(backend.clone());
    let d_cancel = CancellationToken::new();
    daemon.start(d_cancel.clone()).await.unwrap();

    let client = RagentsClient::new(server_url).with_auth_token(Some("client-token".into()));
    let mut watch = client.watch_events(None, 0).await.unwrap();
    let created = client
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_daemon_scope")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_daemon_scope"),
                    workspace_path: ws_dir,
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: Some("Helper".into()),
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text(
                "verify daemon scope",
            )),
        })
        .await
        .unwrap();
    let act_id = created.spawned_activation_id.unwrap();

    let mut succeeded = false;
    while let Some(Ok(env)) = watch.next().await {
        if env.activation_id.as_ref() == Some(&act_id) {
            match env.event {
                SessionEvent::ActivationCompleted { .. } => {
                    succeeded = true;
                    break;
                }
                SessionEvent::ActivationFailed { error, .. } => {
                    panic!("activation failed unexpectedly: {error}");
                }
                _ => {}
            }
        }
    }
    assert!(succeeded);
    let seen = backend.seen_inputs.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert!(seen[0].contains("verify daemon scope"));

    d_cancel.cancel();
    s_cancel.cancel();
}

#[test]
fn test_daemon_config_max_tool_calls_per_turn_defaults_and_zero_disables() {
    let default_toml = r#"
node_id = "node_cfg_default"
server_url = "http://127.0.0.1:8080"
"#;
    let parsed_default: DaemonConfig = toml::from_str(default_toml).unwrap();
    assert_eq!(parsed_default.max_tool_calls_per_turn, 10);
    assert_eq!(parsed_default.effective_max_tool_calls_per_turn(), Some(10));

    let custom_toml = r#"
node_id = "node_cfg_custom"
server_url = "http://127.0.0.1:8080"
max_tool_calls_per_turn = 16
"#;
    let parsed_custom: DaemonConfig = toml::from_str(custom_toml).unwrap();
    assert_eq!(parsed_custom.max_tool_calls_per_turn, 16);
    assert_eq!(parsed_custom.effective_max_tool_calls_per_turn(), Some(16));

    let unlimited_toml = r#"
node_id = "node_cfg_unlimited"
server_url = "http://127.0.0.1:8080"
max_tool_calls_per_turn = 0
"#;
    let parsed_unlimited: DaemonConfig = toml::from_str(unlimited_toml).unwrap();
    assert_eq!(parsed_unlimited.max_tool_calls_per_turn, 0);
    assert_eq!(parsed_unlimited.effective_max_tool_calls_per_turn(), None);
}

#[tokio::test]
async fn test_extension_cache_manager_sha256_mirrors_and_gc_pins() {
    let tmp = tempfile::tempdir().unwrap();
    let src_dir = tmp.path().join("sources");
    std::fs::create_dir_all(&src_dir).unwrap();

    let v1_bytes = b"wasm-blob-v1.0.0";
    let v2_bytes = b"wasm-blob-v1.1.0";
    let v3_bytes = b"wasm-blob-v1.2.0";
    let v4_bytes = b"wasm-blob-v2.0.0";
    let bad_bytes = b"tampered-wasm-blob";

    let p_v1 = src_dir.join("v1.wasm");
    let p_v2 = src_dir.join("v2.wasm");
    let p_v3 = src_dir.join("v3.wasm");
    let p_v4 = src_dir.join("v4.wasm");
    let p_bad = src_dir.join("bad.wasm");
    std::fs::write(&p_v1, v1_bytes).unwrap();
    std::fs::write(&p_v2, v2_bytes).unwrap();
    std::fs::write(&p_v3, v3_bytes).unwrap();
    std::fs::write(&p_v4, v4_bytes).unwrap();
    std::fs::write(&p_bad, bad_bytes).unwrap();

    let sha1 = compute_sha256_file(&p_v1);
    let sha2 = compute_sha256_file(&p_v2);
    let sha3 = compute_sha256_file(&p_v3);
    let sha4 = compute_sha256_file(&p_v4);

    let cache = crate::extension_cache::ExtensionCacheManager::new(tmp.path().join("cache"), 2);
    let shell_id = CanonicalExtensionId::parse("shell").unwrap();

    // Primary serves tampered bytes -> mirror fallback succeeds!
    let art1 = ResolvedExtensionArtifact {
        id: shell_id.clone(),
        kind: ExtensionKind::SessionWasm,
        version: SemVer::parse("1.0.0").unwrap(),
        wasm_url: format!("file://{}", p_bad.display()),
        mirrors: vec![format!("file://{}", p_v1.display())],
        sha256: sha1.clone(),
    };
    let blob1 = cache.ensure_artifact(&art1).await.unwrap();
    assert_eq!(blob1, cache.blob_path_for_sha(&sha1));
    assert_eq!(std::fs::read(&blob1).unwrap(), v1_bytes);

    // Pin v1 under an active activation, then sync v2, v3, and desired v4
    let _pin_guard =
        cache.acquire_activation_pins(&ActivationId::new("act_active"), vec![sha1.clone()]);
    for (ver, p, sha) in [("1.1.0", &p_v2, &sha2), ("1.2.0", &p_v3, &sha3)] {
        cache
            .ensure_artifact(&ResolvedExtensionArtifact {
                id: shell_id.clone(),
                kind: ExtensionKind::SessionWasm,
                version: SemVer::parse(ver).unwrap(),
                wasm_url: format!("file://{}", p.display()),
                mirrors: vec![],
                sha256: sha.clone(),
            })
            .await
            .unwrap();
    }

    cache
        .sync_artifacts(&[ResolvedExtensionArtifact {
            id: shell_id.clone(),
            kind: ExtensionKind::SessionWasm,
            version: SemVer::parse("2.0.0").unwrap(),
            wasm_url: format!("file://{}", p_v4.display()),
            mirrors: vec![],
            sha256: sha4.clone(),
        }])
        .await;

    assert!(
        cache.blob_path_for_sha(&sha1).is_file(),
        "active pin must not be GC'd"
    );
    assert!(
        cache.blob_path_for_sha(&sha4).is_file(),
        "desired blob must be kept"
    );
    assert!(
        cache.blob_path_for_sha(&sha3).is_file(),
        "newest inactive v1.2.0 must be kept"
    );
    assert!(
        cache.blob_path_for_sha(&sha2).is_file(),
        "2nd inactive v1.1.0 must be kept"
    );

    drop(_pin_guard);
    cache.gc_old_versions();
    assert!(
        !cache.blob_path_for_sha(&sha1).exists(),
        "unpinned oldest v1.0.0 should now be evicted"
    );
    assert!(cache.blob_path_for_sha(&sha4).is_file());
    assert!(cache.blob_path_for_sha(&sha3).is_file());
    assert!(cache.blob_path_for_sha(&sha2).is_file());
}

#[tokio::test]
async fn test_extension_cache_rollback_to_cached_version_updates_status() {
    let tmp = tempfile::tempdir().unwrap();
    let p_v1 = tmp.path().join("shell-1.0.0.wasm");
    let p_v2 = tmp.path().join("shell-2.0.0.wasm");
    std::fs::write(&p_v1, b"wasm-bytes-v1").unwrap();
    std::fs::write(&p_v2, b"wasm-bytes-v2").unwrap();

    let sha_v1 = compute_sha256_file(&p_v1);
    let sha_v2 = compute_sha256_file(&p_v2);
    let shell_id = CanonicalExtensionId::parse("shell").unwrap();

    let cache = crate::extension_cache::ExtensionCacheManager::new(tmp.path().join("cache"), 3);

    let art_v1 = ResolvedExtensionArtifact {
        id: shell_id.clone(),
        kind: ExtensionKind::SessionWasm,
        version: SemVer::parse("1.0.0").unwrap(),
        wasm_url: format!("file://{}", p_v1.display()),
        mirrors: vec![],
        sha256: sha_v1.clone(),
    };
    let art_v2 = ResolvedExtensionArtifact {
        id: shell_id.clone(),
        kind: ExtensionKind::SessionWasm,
        version: SemVer::parse("2.0.0").unwrap(),
        wasm_url: format!("file://{}", p_v2.display()),
        mirrors: vec![],
        sha256: sha_v2.clone(),
    };

    // Install 1.0.0 -> upgrade to 2.0.0
    cache.sync_artifacts(&[art_v1.clone()]).await;
    let st_v1 = cache.statuses();
    assert_eq!(st_v1.len(), 1);
    assert_eq!(st_v1[0].version, "1.0.0");
    assert_eq!(st_v1[0].sha256, sha_v1);
    assert_eq!(st_v1[0].state, NodeExtensionState::Ready);

    cache.sync_artifacts(&[art_v2]).await;
    let st_v2 = cache.statuses();
    assert_eq!(st_v2.len(), 1);
    assert_eq!(st_v2[0].version, "2.0.0");
    assert_eq!(st_v2[0].sha256, sha_v2);
    assert_eq!(st_v2[0].state, NodeExtensionState::Ready);

    // Rollback to already-cached 1.0.0: statuses & resolved path MUST switch back to 1.0.0!
    cache.sync_artifacts(&[art_v1]).await;
    let st_rb = cache.statuses();
    assert_eq!(st_rb.len(), 1);
    assert_eq!(st_rb[0].version, "1.0.0");
    assert_eq!(st_rb[0].sha256, sha_v1);
    assert_eq!(st_rb[0].state, NodeExtensionState::Ready);
    assert!(st_rb[0].error.is_none());
    assert_eq!(
        cache.resolve_node_extension_wasm("shell"),
        Ok(cache.blob_path_for_sha(&sha_v1))
    );
}

#[tokio::test]
async fn test_session_extension_hot_reload_at_activation_boundary_without_interrupting_inflight() {
    let manifest_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let editor_wasm = manifest_dir.join(
        "../../extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm",
    );
    let shell_wasm = manifest_dir
        .join("../../extensions/shell/target/wasm32-wasip2/release/ragent_shell_extension.wasm");
    if !editor_wasm.exists() || !shell_wasm.exists() {
        return;
    }

    let store = SqliteStore::open_in_memory().unwrap();
    let state = ApiServerState::new(store.clone(), 5_000);
    let s_cancel = CancellationToken::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = serve_tcp(listener, state, s_cancel.clone()).await.unwrap();
    let server_url = format!("http://{addr}");
    let client = RagentsClient::new(server_url.clone());

    install_test_cluster_wasm(
        &client,
        "file_editor",
        &editor_wasm,
        serde_json::json!({}),
        vec![],
        vec![],
    )
    .await;

    let act1_entered_tx = Arc::new(tokio::sync::Notify::new());
    let allow_act1_finish_tx = Arc::new(tokio::sync::Notify::new());
    let seen_tools: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));

    struct BoundaryBackend {
        step: std::sync::atomic::AtomicUsize,
        act1_entered: Arc<tokio::sync::Notify>,
        allow_act1_finish: Arc<tokio::sync::Notify>,
        seen_tools: Arc<Mutex<Vec<Vec<String>>>>,
    }
    #[async_trait]
    impl ModelBackend for BoundaryBackend {
        async fn create_response(
            &self,
            _endpoint: &ModelEndpointConfig,
            request: CreateResponseBody,
        ) -> Result<ResponseResource, CoreError> {
            let names: Vec<String> = request
                .tools
                .unwrap_or_default()
                .into_iter()
                .filter_map(|t| match t {
                    openresponses_rust::Tool::Function { name, .. } => Some(name),
                    _ => None,
                })
                .collect();
            self.seen_tools.lock().unwrap().push(names);
            let n = self.step.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n == 0 {
                self.act1_entered.notify_one();
                self.allow_act1_finish.notified().await;
            }
            Ok(make_openresponses_resource(
                &format!("resp_hr_{n}"),
                "gpt-4.1",
                vec![Item::assistant_message(format!("done_{n}"))],
                None,
            ))
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let ws = tmp.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    let mut cfg = make_daemon_cfg(
        "node_hr",
        &server_url,
        vec!["gpt-4.1"],
        tmp.path().join("d"),
    );
    cfg.executor_mode = ExecutorMode::InProcess;
    cfg.allowed_workspace_dirs.push(ws.clone());

    let daemon = AgentDaemon::new(cfg).with_model_backend(Arc::new(BoundaryBackend {
        step: std::sync::atomic::AtomicUsize::new(0),
        act1_entered: act1_entered_tx.clone(),
        allow_act1_finish: allow_act1_finish_tx.clone(),
        seen_tools: seen_tools.clone(),
    }));
    let d_cancel = CancellationToken::new();
    daemon.start(d_cancel.clone()).await.unwrap();

    let mut watch = client.watch_events(None, 0).await.unwrap();
    let created = client
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_hot_reload")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_hr"),
                    workspace_path: ws,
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
            initial_message: Some(EnqueueSessionMessageRequest::from_text("act 1")),
        })
        .await
        .unwrap();
    let sess_id = SessionId::new(created.session.metadata.id);
    let act1 = created.spawned_activation_id.unwrap();

    act1_entered_tx.notified().await;

    install_test_cluster_wasm(
        &client,
        "shell",
        &shell_wasm,
        serde_json::json!({}),
        vec![],
        vec![],
    )
    .await;

    allow_act1_finish_tx.notify_one();
    while let Some(Ok(env)) = watch.next().await {
        if env.activation_id.as_ref() == Some(&act1)
            && matches!(env.event, SessionEvent::ActivationCompleted { .. })
        {
            break;
        }
    }

    let enq2 = client
        .enqueue_session_message(
            &sess_id,
            QueueKind::Pending,
            EnqueueSessionMessageRequest::from_text("act 2"),
        )
        .await
        .unwrap();
    let act2 = enq2.spawned_activation_id.unwrap();
    while let Some(Ok(env)) = watch.next().await {
        if env.activation_id.as_ref() == Some(&act2) {
            match env.event {
                SessionEvent::ActivationCompleted { .. } => break,
                SessionEvent::ActivationFailed { error, .. } => panic!("act2 failed: {error}"),
                _ => {}
            }
        }
    }

    let tools_history = seen_tools.lock().unwrap();
    assert_eq!(tools_history.len(), 2);
    assert!(!tools_history[0].contains(&"shell".to_string()));
    assert!(tools_history[1].contains(&"shell".to_string()));

    d_cancel.cancel();
    s_cancel.cancel();
}

#[tokio::test]
async fn test_local_dev_extensions_hot_debug_skips_cache_and_sha256() {
    let manifest_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let editor_wasm = manifest_dir.join(
        "../../extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm",
    );
    if !editor_wasm.exists() {
        return;
    }

    let tmp = tempfile::tempdir().unwrap();
    let dev_dir = tmp.path().join("my_dev_ext");
    std::fs::create_dir_all(&dev_dir).unwrap();
    std::fs::copy(
        &editor_wasm,
        dev_dir.join("ragent_file_editor_extension.wasm"),
    )
    .unwrap();
    std::fs::write(
        dev_dir.join("ragent-ext.toml"),
        r#"
[package]
name = "file_editor"
version = "0.1.0"
kind = "session_wasm"
wasm_file = "ragent_file_editor_extension.wasm"
"#,
    )
    .unwrap();

    let cache = crate::extension_cache::ExtensionCacheManager::new(tmp.path().join("cache"), 3);
    let eff = EffectiveExtensionSpec {
        id: CanonicalExtensionId::local_dev("my_editor").unwrap(),
        source: ExtensionArtifactSource::LocalDev {
            dir: dev_dir.clone(),
        },
        enabled: true,
        config: serde_json::json!({}),
        allowed_dirs: vec![],
        filter_env: vec![],
    };
    let (resolved, _guard) = cache
        .resolve_effective_extensions(&[eff], &ActivationId::new("act_local_dev"))
        .await
        .unwrap();
    assert_eq!(resolved.len(), 1);
    assert_eq!(
        resolved[0].path,
        dev_dir
            .join("ragent_file_editor_extension.wasm")
            .to_string_lossy()
    );
    assert!(resolved[0].sha256.is_empty());
    assert!(
        cache.list_cached_entries().is_empty(),
        "local_dev must NOT enter global cache"
    );
}
