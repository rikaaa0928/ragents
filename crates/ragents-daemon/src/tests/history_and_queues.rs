use super::*;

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
