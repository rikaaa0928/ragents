use super::*;

#[test]
fn test_partition_tool_call_batches_read_read_write_read() {
    use crate::runner::{partition_tool_call_batches, ToolCallBatch};

    assert_eq!(
        partition_tool_call_batches(&[true, true, false, true], 10),
        vec![
            ToolCallBatch::Concurrent(vec![0, 1]),
            ToolCallBatch::Sequential(2),
            ToolCallBatch::Concurrent(vec![3]),
        ]
    );

    assert_eq!(partition_tool_call_batches(&[], 10), vec![]);

    assert_eq!(
        partition_tool_call_batches(&[false, false], 10),
        vec![ToolCallBatch::Sequential(0), ToolCallBatch::Sequential(1)]
    );

    assert_eq!(
        partition_tool_call_batches(&[true, true, true, true, true], 2),
        vec![
            ToolCallBatch::Concurrent(vec![0, 1]),
            ToolCallBatch::Concurrent(vec![2, 3]),
            ToolCallBatch::Concurrent(vec![4]),
        ]
    );
}

#[tokio::test]
async fn test_wasm_plugin_concurrent_invoke_pooling_runs_in_parallel() {
    let sh_wasm = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(
        "../../extensions/session_history/target/wasm32-wasip2/release/ragent_session_history_extension.wasm",
    );
    if !sh_wasm.exists() {
        return;
    }

    struct BarrierHost {
        barrier: tokio::sync::Barrier,
    }

    #[async_trait]
    impl CoreHost for BarrierHost {
        async fn load_effective_context(&self) -> Result<Vec<Item>, CoreError> {
            Ok(vec![])
        }
        async fn commit_model_output(
            &self,
            _turn_id: &TurnId,
            _response_id: Option<String>,
            _items: Vec<Item>,
            _usage: Option<Usage>,
        ) -> Result<BatchSeq, CoreError> {
            Ok(BatchSeq::new(1))
        }
        async fn commit_tool_output(
            &self,
            _turn_id: &TurnId,
            _call_id: &str,
            _tool_name: &str,
            _success: bool,
            _duration_ms: u64,
            _items: Vec<Item>,
        ) -> Result<BatchSeq, CoreError> {
            Ok(BatchSeq::new(1))
        }
        async fn emit_event(
            &self,
            _turn_id: Option<TurnId>,
            _event: SessionEvent,
        ) -> Result<(), CoreError> {
            Ok(())
        }
        async fn check_permission(
            &self,
            _extension_id: Option<&str>,
            _capability: CapabilityRequest,
            _reason: Option<String>,
        ) -> Result<PermissionOutcome, CoreError> {
            Ok(PermissionOutcome::allowed())
        }
        async fn query_session_history(
            &self,
            _request: SessionHistoryQueryRequest,
        ) -> Result<SessionHistoryQueryResponse, CoreError> {
            tokio::time::timeout(std::time::Duration::from_secs(3), self.barrier.wait())
                .await
                .expect("two pooled WasmPlugin invocations must reach barrier concurrently");
            Ok(SessionHistoryQueryResponse {
                ok: true,
                workspace_scope: Some("/tmp".into()),
                ..Default::default()
            })
        }
    }

    let tmp = tempfile::tempdir().expect("tempdir");
    let host: Arc<dyn CoreHost> = Arc::new(BarrierHost {
        barrier: tokio::sync::Barrier::new(2),
    });
    let sandbox = Arc::new(SandboxState::from_policy(
        SandboxMode::Auto,
        tmp.path(),
        tmp.path(),
        &PermissionPolicyLayer::default(),
    ));
    let plugin = crate::hooks::runtime::WasmPlugin::load_from_file_with_host(
        "session_history",
        &sh_wasm,
        tmp.path(),
        &[tmp.path().to_path_buf()],
        Some(host),
        sandbox,
    )
    .await
    .expect("load session_history wasm");
    plugin.initialize(&serde_json::Value::Null).await.unwrap();

    let req1 = HookRequest {
        hook: HOOK_TOOLS_CALL.into(),
        protocol_version: 1,
        invocation_id: 1,
        iteration: Some(1),
        payload: serde_json::json!({
            "call_id": "c1",
            "tool_id": "t1",
            "name": "session_history_list",
            "arguments": {}
        }),
    };
    let req2 = HookRequest {
        hook: HOOK_TOOLS_CALL.into(),
        protocol_version: 1,
        invocation_id: 2,
        iteration: Some(1),
        payload: serde_json::json!({
            "call_id": "c2",
            "tool_id": "t1",
            "name": "session_history_list",
            "arguments": {}
        }),
    };

    let (r1, r2) = tokio::join!(plugin.invoke(&req1), plugin.invoke(&req2));
    assert!(r1.is_ok(), "r1 failed: {r1:?}");
    assert!(r2.is_ok(), "r2 failed: {r2:?}");
    plugin.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_in_process_executor_batches_read_read_write_read_in_order() {
    let sh_wasm = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(
        "../../extensions/session_history/target/wasm32-wasip2/release/ragent_session_history_extension.wasm",
    );
    let editor_wasm = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(
        "../../extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm",
    );
    if !sh_wasm.exists() || !editor_wasm.exists() {
        return;
    }

    struct BatchTestHost {
        items: Mutex<Vec<Item>>,
        timeline: Mutex<Vec<String>>,
        read_barrier: tokio::sync::Barrier,
    }

    #[async_trait]
    impl CoreHost for BatchTestHost {
        async fn load_effective_context(&self) -> Result<Vec<Item>, CoreError> {
            Ok(self.items.lock().unwrap().clone())
        }
        async fn commit_model_output(
            &self,
            _turn_id: &TurnId,
            _response_id: Option<String>,
            items: Vec<Item>,
            _usage: Option<Usage>,
        ) -> Result<BatchSeq, CoreError> {
            self.items.lock().unwrap().extend(items);
            Ok(BatchSeq::new(1))
        }
        async fn commit_tool_output(
            &self,
            _turn_id: &TurnId,
            call_id: &str,
            tool_name: &str,
            _success: bool,
            _duration_ms: u64,
            items: Vec<Item>,
        ) -> Result<BatchSeq, CoreError> {
            self.timeline
                .lock()
                .unwrap()
                .push(format!("commit:{call_id}:{tool_name}"));
            self.items.lock().unwrap().extend(items);
            Ok(BatchSeq::new(2))
        }
        async fn emit_event(
            &self,
            _turn_id: Option<TurnId>,
            event: SessionEvent,
        ) -> Result<(), CoreError> {
            if let SessionEvent::ToolCallStarted { call_id, name } = event {
                self.timeline
                    .lock()
                    .unwrap()
                    .push(format!("start:{call_id}:{name}"));
            }
            Ok(())
        }
        async fn check_permission(
            &self,
            _extension_id: Option<&str>,
            _capability: CapabilityRequest,
            _reason: Option<String>,
        ) -> Result<PermissionOutcome, CoreError> {
            Ok(PermissionOutcome::allowed())
        }
        async fn query_session_history(
            &self,
            _request: SessionHistoryQueryRequest,
        ) -> Result<SessionHistoryQueryResponse, CoreError> {
            tokio::time::timeout(std::time::Duration::from_secs(3), self.read_barrier.wait())
                .await
                .expect("two reads in Batch 1 must run concurrently");
            Ok(SessionHistoryQueryResponse {
                ok: true,
                workspace_scope: Some("ws".into()),
                ..Default::default()
            })
        }
    }

    let tmp = tempfile::tempdir().expect("tempdir");
    let ws_root = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_root).unwrap();
    let target_file = ws_root.join("batch_note.txt");

    let host = Arc::new(BatchTestHost {
        items: Mutex::new(vec![Item::user_message("run read, read, write, read")]),
        timeline: Mutex::new(Vec::new()),
        read_barrier: tokio::sync::Barrier::new(2),
    });

    // Turn 1: [read(session_history_list), read(session_history_list), write(write_file), read(read_file)]
    let resp1 = make_openresponses_resource(
        "resp_batch_1",
        "gpt-4.1",
        vec![
            Item::FunctionCall {
                id: None,
                call_id: "c0_read1".into(),
                name: "session_history_list".into(),
                arguments: "{}".into(),
                status: None,
            },
            Item::FunctionCall {
                id: None,
                call_id: "c1_read2".into(),
                name: "session_history_list".into(),
                arguments: "{}".into(),
                status: None,
            },
            Item::FunctionCall {
                id: None,
                call_id: "c2_write".into(),
                name: "write".into(),
                arguments: serde_json::json!({
                    "path": target_file.to_string_lossy(),
                    "content": "written_in_batch_2"
                })
                .to_string(),
                status: None,
            },
            Item::FunctionCall {
                id: None,
                call_id: "c3_read3".into(),
                name: "read".into(),
                arguments: serde_json::json!({
                    "path": target_file.to_string_lossy()
                })
                .to_string(),
                status: None,
            },
        ],
        None,
    );
    let resp2 = make_openresponses_resource(
        "resp_batch_2",
        "gpt-4.1",
        vec![Item::assistant_message("All 3 batches done.")],
        None,
    );

    let cfg = ConfigRevision::new_merged(
        "Base.".into(),
        ModelRequestSpec::new("gpt-4.1"),
        vec![
            ExtensionSpec {
                name: "session_history".into(),
                path: sh_wasm.to_string_lossy().into_owned(),
                enabled: true,
                config: serde_json::json!({}),
                allowed_dirs: vec![],
                filter_env: vec![],
                ..Default::default()
            },
            ExtensionSpec {
                name: "file_editor".into(),
                path: editor_wasm.to_string_lossy().into_owned(),
                enabled: true,
                config: serde_json::json!({}),
                allowed_dirs: vec![],
                filter_env: vec![],
                ..Default::default()
            },
        ],
    );

    let run_spec = CoreRunSpec {
        session_id: SessionId::new("sess_batch"),
        activation_id: ActivationId::new("act_batch"),
        workspace_root: ws_root,
        session_tmp_dir: tmp.path().join("tmp"),
        extra_tmp_dirs: vec![],
        ancestor_tmp_dirs: vec![],
        effective_config: cfg,
        effective_permissions: PermissionPolicyLayer::default(),
        tool_policy: QueueToolPolicy::default(),
        model_endpoint: ModelEndpointConfig {
            base_url: "http://127.0.0.1:9999/v1".into(),
            api_key: "sk-test".into(),
            ..Default::default()
        },
        max_turns: Some(4),
        max_tool_calls_per_turn: Some(DEFAULT_MAX_TOOL_CALLS_PER_TURN),
    };

    let model = Arc::new(MockModelBackend {
        responses: Mutex::new(vec![resp1, resp2]),
    });

    let summary = InProcessExecutor
        .execute(run_spec, host.clone(), model, CancellationToken::new())
        .await
        .expect("batched executor should succeed");
    assert_eq!(summary.final_text, "All 3 batches done.");

    let timeline = host.timeline.lock().unwrap().clone();
    assert_eq!(
        timeline,
        vec![
            // Batch 1 (concurrent)
            "start:c0_read1:session_history_list",
            "start:c1_read2:session_history_list",
            "commit:c0_read1:session_history_list",
            "commit:c1_read2:session_history_list",
            // Batch 2 (sequential write)
            "start:c2_write:write",
            "commit:c2_write:write",
            // Batch 3 (read after write)
            "start:c3_read3:read",
            "commit:c3_read3:read",
        ],
        "unexpected batch execution timeline: {timeline:?}"
    );

    let items = host.items.lock().unwrap();
    let outputs: Vec<(String, String)> = items
        .iter()
        .filter_map(|item| match item {
            Item::FunctionCallOutput {
                call_id, output, ..
            } => Some((call_id.clone(), format!("{output:?}"))),
            _ => None,
        })
        .collect();
    assert_eq!(outputs.len(), 4);
    assert_eq!(outputs[0].0, "c0_read1");
    assert_eq!(outputs[1].0, "c1_read2");
    assert_eq!(outputs[2].0, "c2_write");
    assert_eq!(outputs[3].0, "c3_read3");
    assert!(
        outputs[3].1.contains("written_in_batch_2"),
        "Batch 3 read_file must observe Batch 2 write_file output: {:?}",
        outputs[3]
    );
}

#[test]
fn test_sandbox_writable_implies_readable_respecting_denies() {
    let tmp = tempfile::tempdir().unwrap();
    let ws = tmp.path().join("ws");
    let ext_write = tmp.path().join("ext_write");
    let ext_write_locked = ext_write.join("locked");
    let ext_secret = ext_write.join("secret");
    let ws_secret = ws.join(".env");
    std::fs::create_dir_all(&ext_write_locked).unwrap();
    std::fs::create_dir_all(&ext_secret).unwrap();
    std::fs::create_dir_all(&ws).unwrap();
    std::fs::write(&ws_secret, "SECRET=1").unwrap();

    let policy = PermissionPolicyLayer {
        file_read: Some(RuleSet {
            allow: Some(vec![".".to_string()]),
            deny: Some(vec![
                ws_secret.to_string_lossy().into_owned(),
                ext_secret.to_string_lossy().into_owned(),
            ]),
            default: Some(DefaultPermissionDecision::Ask),
        }),
        file_write: Some(RuleSet {
            allow: Some(vec![
                ".".to_string(),
                ext_write.to_string_lossy().into_owned(),
            ]),
            deny: Some(vec![ext_write_locked.to_string_lossy().into_owned()]),
            default: Some(DefaultPermissionDecision::Ask),
        }),
        ..Default::default()
    };

    let sess_tmp = tmp.path().join("sess_tmp");
    std::fs::create_dir_all(&sess_tmp).unwrap();
    let sandbox =
        SandboxState::from_policy_with_extra_tmp(SandboxMode::Auto, &ws, &sess_tmp, &[], &policy);

    assert!(sandbox.is_path_writable(&ext_write.join("a.txt")));
    assert!(sandbox.is_path_readable(&ext_write.join("a.txt")));
    assert!(!sandbox.is_path_writable(&ext_write_locked.join("b.txt")));
    assert!(!sandbox.is_path_readable(&ext_write_locked.join("b.txt")));
    assert!(!sandbox.is_path_readable(&ext_secret.join("k.txt")));
    assert!(sandbox.is_read_denied(&ws_secret));
    assert!(!sandbox.is_path_readable(&ws_secret));
}

#[tokio::test]
async fn test_wasi_https_does_not_panic_on_rustls_crypto_provider() {
    crate::ensure_rustls_crypto_provider();
    assert!(rustls::crypto::CryptoProvider::get_default().is_some());

    let editor_wasm_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm");
    if !editor_wasm_path.exists() {
        return;
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accept_task = tokio::spawn(async move {
        if let Ok((socket, _)) = listener.accept().await {
            drop(socket);
        }
    });

    let base_tmp =
        std::env::temp_dir().join(format!("ragents-wasi-https-{}", uuid::Uuid::now_v7()));
    let ws_root = base_tmp.join("ws");
    let sess_tmp = base_tmp.join("tmp");
    std::fs::create_dir_all(&ws_root).unwrap();
    std::fs::create_dir_all(&sess_tmp).unwrap();

    let host = Arc::new(MockCoreHost::default());
    let sandbox = Arc::new(SandboxState::from_policy(
        SandboxMode::Auto,
        &ws_root,
        &sess_tmp,
        &PermissionPolicyLayer::default(),
    ));
    let plugin = crate::hooks::runtime::WasmPlugin::load_from_file_with_host(
        "file_editor",
        &editor_wasm_path,
        &ws_root,
        &[sess_tmp],
        Some(host),
        sandbox,
    )
    .await
    .unwrap();

    // Connecting to a non-TLS local TCP listener over https:// must return a clean TLS/transport error
    // rather than panicking inside `rustls::ClientConfig::builder()`.
    let res = plugin
        .invoke_wasi_http_for_test("GET", &format!("https://{addr}/ping"))
        .await;
    assert!(res.is_err(), "expected clean TLS error instead of {res:?}");

    let _ = accept_task.await;
    let _ = std::fs::remove_dir_all(&base_tmp);
}

#[tokio::test]
async fn test_sse_stream_handles_keepalive_comments_and_times_out_when_stalled() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // Case 1: Slow upstream emitting `: keepalive\n\n` comments every 25ms keeps a 70ms idle timeout alive.
    let listener_ok = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_ok = listener_ok.local_addr().unwrap();
    let srv_ok = tokio::spawn(async move {
        if let Ok((mut sock, _)) = listener_ok.accept().await {
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf).await;
            let resp_headers =
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n";
            let _ = sock.write_all(resp_headers.as_bytes()).await;
            let _ = sock
                .write_all(
                    b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_ka\"}}\n\n",
                )
                .await;
            for _ in 0..3 {
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                let _ = sock.write_all(b": keepalive\n\n").await;
            }
            let _ = sock
                .write_all(
                    b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n",
                )
                .await;
            let _ = sock.write_all(b"data: [DONE]\n\n").await;
            let _ = sock.shutdown().await;
        }
    });

    let backend = crate::OpenResponsesModelBackend;
    let endpoint_ok = ModelEndpointConfig {
        base_url: format!("http://{addr_ok}"),
        api_key: "sk-test".to_string(),
        ..Default::default()
    };
    let req_json = serde_json::json!({
        "model": "test-model",
        "input": [],
        "stream": true,
    });
    let res_ok = backend
        .create_response_raw_streaming_with_timeouts(
            &endpoint_ok,
            req_json.clone(),
            None,
            std::time::Duration::from_secs(2),
            std::time::Duration::from_secs(2),
            std::time::Duration::from_millis(70),
        )
        .await
        .expect("keepalive comments should prevent idle timeout and complete cleanly");
    assert_eq!(res_ok.id, "resp_ka");
    assert_eq!(res_ok.output.len(), 1);
    let _ = srv_ok.await;

    // Case 2: Half-open proxy stall (headers + initial chunk sent, then silence forever without FIN/RST)
    // must fail cleanly with idle timeout instead of hanging indefinitely.
    let listener_stall = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_stall = listener_stall.local_addr().unwrap();
    let (hold_tx, hold_rx) = tokio::sync::watch::channel(false);
    let srv_stall = tokio::spawn(async move {
        let mut kept_sockets = Vec::new();
        let mut rx = hold_rx;
        loop {
            tokio::select! {
                accepted = listener_stall.accept() => {
                    if let Ok((mut sock, _)) = accepted {
                        let mut buf = [0u8; 4096];
                        let _ = sock.read(&mut buf).await;
                        let resp_headers = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n";
                        let _ = sock.write_all(resp_headers.as_bytes()).await;
                        let _ = sock
                            .write_all(b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_stall\"}}\n\n")
                            .await;
                        kept_sockets.push(sock);
                    }
                }
                _ = rx.changed() => {
                    if *rx.borrow() {
                        break;
                    }
                }
            }
        }
    });

    let endpoint_stall = ModelEndpointConfig {
        base_url: format!("http://{addr_stall}"),
        api_key: "sk-test".to_string(),
        ..Default::default()
    };
    let err = backend
        .create_response_raw_streaming_with_timeouts(
            &endpoint_stall,
            req_json,
            None,
            std::time::Duration::from_secs(2),
            std::time::Duration::from_secs(2),
            std::time::Duration::from_millis(60),
        )
        .await
        .expect_err("stalled SSE stream must time out instead of hanging forever");
    assert!(
        err.to_string().contains("SSE stream idle timed out"),
        "unexpected error: {err}"
    );
    let _ = hold_tx.send(true);
    let _ = srv_stall.await;
}
