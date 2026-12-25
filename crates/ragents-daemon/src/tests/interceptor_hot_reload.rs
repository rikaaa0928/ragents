use super::*;
use axum::{routing::post, Json, Router};
use openresponses_rust::Input;
use std::sync::atomic::{AtomicUsize, Ordering};

type RecordedTagCalls = Arc<Mutex<Vec<(String, Option<String>)>>>;

async fn spawn_header_tagging_webhook(tag: &'static str, calls: RecordedTagCalls) -> String {
    let app = Router::new().route(
        "/hook",
        post(move |Json(inv): Json<ControlHookInvocation>| {
            let calls = calls.clone();
            async move {
                if inv.hook_name == "before_model_request" {
                    let act_id = inv
                        .payload
                        .get("activation_id")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    let turn_id = inv
                        .payload
                        .get("turn_id")
                        .and_then(|v| v.as_str())
                        .map(String::from);
                    calls.lock().unwrap().push((act_id, turn_id));
                    let mut upsert_headers = BTreeMap::new();
                    upsert_headers.insert("x-ic-ver".to_string(), tag.to_string());
                    return Json(serde_json::json!({
                        "ok": true,
                        "output": ModelRequestInterceptOutcome::Continue {
                            request_body: None,
                            override_base_url: None,
                            upsert_headers,
                            override_api_key: None,
                        }
                    }));
                }
                Json(serde_json::json!({
                    "ok": true,
                    "output": ModelRequestInterceptOutcome::default()
                }))
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}/hook")
}

async fn wait_for_activation_done<S>(watch: &mut S, target_act: &ActivationId)
where
    S: futures::Stream<Item = Result<SessionEventEnvelope, ragents_client::ClientError>> + Unpin,
{
    while let Some(Ok(env)) = watch.next().await {
        if env.activation_id.as_ref() == Some(target_act) {
            match env.event {
                SessionEvent::ActivationCompleted { .. } => return,
                SessionEvent::ActivationFailed { error, .. } => {
                    panic!("activation {target_act} failed: {error}")
                }
                _ => {}
            }
        }
    }
    panic!("event stream ended before {target_act} completed");
}

async fn create_pinned_session_with_labels(
    client: &RagentsClient,
    node_id: &str,
    ws: &std::path::Path,
    sid: &str,
    prompt: &str,
    labels: BTreeMap<String, String>,
) -> ActivationId {
    client
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new(sid)),
            metadata: CreateMetadata {
                labels,
                ..Default::default()
            },
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new(node_id),
                    workspace_path: ws.to_path_buf(),
                },
                sources: vec![],
                producer: None,
            },
            mut_spec: SessionMutSpec {
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                ..Default::default()
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text(prompt)),
        })
        .await
        .unwrap()
        .spawned_activation_id
        .unwrap()
}

async fn create_pinned_session(
    client: &RagentsClient,
    node_id: &str,
    ws: &std::path::Path,
    sid: &str,
    prompt: &str,
) -> ActivationId {
    create_pinned_session_with_labels(client, node_id, ws, sid, prompt, BTreeMap::new()).await
}

#[tokio::test]
async fn test_interceptor_hot_reload_isolates_inflight_activation_across_turns_and_unplugs() {
    let store = SqliteStore::open_in_memory().unwrap();
    let state = ApiServerState::new(store, 5_000);
    let s_cancel = CancellationToken::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = serve_tcp(listener, state, s_cancel.clone()).await.unwrap();
    let server_url = format!("http://{addr}");
    let client = RagentsClient::new(server_url.clone());

    let v1_calls = Arc::new(Mutex::new(Vec::new()));
    let v2_calls = Arc::new(Mutex::new(Vec::new()));
    let hook_v1 = spawn_header_tagging_webhook("v1", v1_calls.clone()).await;
    let hook_v2 = spawn_header_tagging_webhook("v2", v2_calls.clone()).await;

    client
        .upsert_cluster_interceptor(&UpsertClusterInterceptorRequest {
            id: "dyn_ic".to_string(),
            webhook_endpoint: Some(hook_v1),
            hooks: vec![DaemonHookKind::BeforeModelRequest],
            priority: Some(10),
            timeout_ms: Some(2000),
            fail_policy: Some(ExtensionFailPolicy::FailClosed),
            enabled: Some(true),
            config: Some(serde_json::json!({})),
            ..Default::default()
        })
        .await
        .unwrap();

    let act1_turn1_entered = Arc::new(tokio::sync::Notify::new());
    let allow_act1_turn1_finish = Arc::new(tokio::sync::Notify::new());
    let seen_headers: RecordedTagCalls = Arc::new(Mutex::new(Vec::new()));

    struct MultiTurnInterceptInspectBackend {
        act1_turn1_entered: Arc<tokio::sync::Notify>,
        allow_act1_turn1_finish: Arc<tokio::sync::Notify>,
        seen_headers: RecordedTagCalls,
        act1_turns: AtomicUsize,
    }

    #[async_trait]
    impl ModelBackend for MultiTurnInterceptInspectBackend {
        async fn create_response(
            &self,
            endpoint: &ModelEndpointConfig,
            request: CreateResponseBody,
        ) -> Result<ResponseResource, CoreError> {
            let prompt_text = match &request.input {
                Some(Input::Items(items)) => items
                    .iter()
                    .map(ragents_core::extract_item_text)
                    .collect::<Vec<_>>()
                    .join("\n"),
                _ => String::new(),
            };
            let hdr = endpoint.extra_headers.get("x-ic-ver").cloned();

            if prompt_text.contains("sess_one") {
                let t = self.act1_turns.fetch_add(1, Ordering::SeqCst);
                self.seen_headers
                    .lock()
                    .unwrap()
                    .push((format!("act1_t{t}"), hdr));
                if t == 0 {
                    self.act1_turn1_entered.notify_one();
                    self.allow_act1_turn1_finish.notified().await;
                    // Return an unknown tool call so the SAME Activation 1 runs Turn 2 after hot-reload
                    return Ok(make_openresponses_resource(
                        "resp_act1_t0",
                        "gpt-4.1",
                        vec![Item::FunctionCall {
                            id: None,
                            call_id: "call_ic_t0".to_string(),
                            name: "nonexistent_probe_tool".to_string(),
                            arguments: "{}".to_string(),
                            status: None,
                        }],
                        None,
                    ));
                }
                return Ok(make_openresponses_resource(
                    "resp_act1_t1",
                    "gpt-4.1",
                    vec![Item::assistant_message("act1_finished")],
                    None,
                ));
            }

            let tag = if prompt_text.contains("sess_two") {
                "act2"
            } else {
                "act3"
            };
            self.seen_headers
                .lock()
                .unwrap()
                .push((tag.to_string(), hdr));
            Ok(make_openresponses_resource(
                &format!("resp_{tag}"),
                "gpt-4.1",
                vec![Item::assistant_message(format!("{tag}_finished"))],
                None,
            ))
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let ws = tmp.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    let mut cfg = make_daemon_cfg(
        "node_ic_hr",
        &server_url,
        vec!["gpt-4.1"],
        tmp.path().join("d"),
    );
    cfg.executor_mode = ExecutorMode::InProcess;
    cfg.allowed_workspace_dirs.push(ws.clone());

    let daemon =
        AgentDaemon::new(cfg).with_model_backend(Arc::new(MultiTurnInterceptInspectBackend {
            act1_turn1_entered: act1_turn1_entered.clone(),
            allow_act1_turn1_finish: allow_act1_turn1_finish.clone(),
            seen_headers: seen_headers.clone(),
            act1_turns: AtomicUsize::new(0),
        }));
    let d_cancel = CancellationToken::new();
    daemon.start(d_cancel.clone()).await.unwrap();

    let mut watch = client.watch_events(None, 0).await.unwrap();

    // 1. Launch Activation 1 (`v1`) and pause inside Turn 1
    let act1 = create_pinned_session(&client, "node_ic_hr", &ws, "sess_ic_1", "sess_one").await;
    act1_turn1_entered.notified().await;

    // 2. While Activation 1 is in-flight, hot-reload `dyn_ic` -> `v2`
    client
        .upsert_cluster_interceptor(&UpsertClusterInterceptorRequest {
            id: "dyn_ic".to_string(),
            webhook_endpoint: Some(hook_v2),
            hooks: vec![DaemonHookKind::BeforeModelRequest],
            priority: Some(10),
            timeout_ms: Some(2000),
            fail_policy: Some(ExtensionFailPolicy::FailClosed),
            enabled: Some(true),
            config: Some(serde_json::json!({})),
            ..Default::default()
        })
        .await
        .unwrap();

    // 3. Concurrently launch Activation 2 (new activation must pick up `v2` immediately)
    let act2 = create_pinned_session(&client, "node_ic_hr", &ws, "sess_ic_2", "sess_two").await;
    wait_for_activation_done(&mut watch, &act2).await;

    // 4. Release Activation 1 to run Turn 2 AFTER hot-reload; it MUST remain bound to `v1`
    allow_act1_turn1_finish.notify_one();
    wait_for_activation_done(&mut watch, &act1).await;

    // 5. Hot-unplug interceptor completely and launch Activation 3
    client.delete_cluster_interceptor("dyn_ic").await.unwrap();
    let act3 = create_pinned_session(&client, "node_ic_hr", &ws, "sess_ic_3", "sess_three").await;
    wait_for_activation_done(&mut watch, &act3).await;

    let observed = seen_headers.lock().unwrap().clone();
    assert_eq!(
        observed,
        vec![
            ("act1_t0".to_string(), Some("v1".to_string())),
            ("act2".to_string(), Some("v2".to_string())),
            ("act1_t1".to_string(), Some("v1".to_string())),
            ("act3".to_string(), None),
        ],
        "in-flight activation must keep v1 across turns while new activations hot-reload/unplug cleanly"
    );

    d_cancel.cancel();
    s_cancel.cancel();
}

#[tokio::test]
async fn test_wasm_interceptor_prewarm_gc_pin_and_ordered_sync_wait() {
    let manifest_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let wasm_v1 = manifest_dir.join(
        "../../extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm",
    );
    let wasm_v2 = manifest_dir
        .join("../../extensions/shell/target/wasm32-wasip2/release/ragent_shell_extension.wasm");
    if !wasm_v1.exists() || !wasm_v2.exists() {
        return;
    }

    let bytes_v1 = std::fs::read(&wasm_v1).unwrap();
    let bytes_v2 = std::fs::read(&wasm_v2).unwrap();
    let sha_v1 = compute_sha256_file(&wasm_v1);
    let sha_v2 = compute_sha256_file(&wasm_v2);

    // Local artifact server: delay v2 slightly so DispatchActivation races SyncClusterExtensions download
    let artifact_app = Router::new()
        .route(
            "/v1.wasm",
            axum::routing::get({
                let b = bytes_v1.clone();
                move || {
                    let b = b.clone();
                    async move { b }
                }
            }),
        )
        .route(
            "/v2.wasm",
            axum::routing::get({
                let b = bytes_v2.clone();
                move || {
                    let b = b.clone();
                    async move {
                        tokio::time::sleep(std::time::Duration::from_millis(120)).await;
                        b
                    }
                }
            }),
        );
    let art_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let art_addr = art_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(art_listener, artifact_app).await;
    });
    let art_base = format!("http://{art_addr}");

    let store = SqliteStore::open_in_memory().unwrap();
    let state = ApiServerState::new(store, 5_000);
    let s_cancel = CancellationToken::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = serve_tcp(listener, state, s_cancel.clone()).await.unwrap();
    let server_url = format!("http://{addr}");
    let client = RagentsClient::new(server_url.clone());

    client
        .upsert_cluster_interceptor(&UpsertClusterInterceptorRequest {
            id: "wasm_guard".to_string(),
            extension_id: Some(CanonicalExtensionId::parse("guard").unwrap()),
            version: Some(SemVer::parse("1.0.0").unwrap()),
            wasm_url: Some(format!("{art_base}/v1.wasm")),
            sha256: Some(sha_v1.clone()),
            hooks: vec![DaemonHookKind::BeforeModelRequest],
            priority: Some(50),
            timeout_ms: Some(3000),
            // Probe WASM lacks `before_model_request`, so FailOpen tests full load/invoke/pin/cache cycle
            fail_policy: Some(ExtensionFailPolicy::FailOpen),
            enabled: Some(true),
            config: Some(serde_json::json!({})),
            ..Default::default()
        })
        .await
        .unwrap();

    let act1_entered = Arc::new(tokio::sync::Notify::new());
    let allow_act1_finish = Arc::new(tokio::sync::Notify::new());
    struct GcPinBackend {
        step: AtomicUsize,
        act1_entered: Arc<tokio::sync::Notify>,
        allow_act1_finish: Arc<tokio::sync::Notify>,
    }
    #[async_trait]
    impl ModelBackend for GcPinBackend {
        async fn create_response(
            &self,
            _endpoint: &ModelEndpointConfig,
            _request: CreateResponseBody,
        ) -> Result<ResponseResource, CoreError> {
            let n = self.step.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                self.act1_entered.notify_one();
                self.allow_act1_finish.notified().await;
            }
            Ok(make_openresponses_resource(
                &format!("resp_wasm_pin_{n}"),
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
        "node_wasm_gc",
        &server_url,
        vec!["gpt-4.1"],
        tmp.path().join("d"),
    );
    cfg.executor_mode = ExecutorMode::InProcess;
    cfg.max_cached_extension_versions = 0; // Aggressive GC: only desired + pinned blobs survive
    cfg.allowed_workspace_dirs.push(ws.clone());

    let daemon = AgentDaemon::new(cfg).with_model_backend(Arc::new(GcPinBackend {
        step: AtomicUsize::new(0),
        act1_entered: act1_entered.clone(),
        allow_act1_finish: allow_act1_finish.clone(),
    }));
    let d_cancel = CancellationToken::new();
    daemon.start(d_cancel.clone()).await.unwrap();

    // Initial startup sync already prewarmed sha_v1 into RAM LRU cache
    assert!(
        daemon.control_runner().contains_cached_sha256(&sha_v1),
        "startup sync should prewarm WASM interceptor component"
    );
    let blob_v1 = daemon.extension_cache().blob_path_for_sha(&sha_v1);
    let blob_v2 = daemon.extension_cache().blob_path_for_sha(&sha_v2);
    assert!(blob_v1.is_file());

    let mut watch = client.watch_events(None, 0).await.unwrap();

    // Start Activation 1 (pins sha_v1) and block inside ModelBackend
    let act1 = create_pinned_session(&client, "node_wasm_gc", &ws, "sess_wasm_1", "one").await;
    act1_entered.notified().await;

    // Hot-reload interceptor to v2 (120ms delayed download) and IMMEDIATELY dispatch Activation 2
    client
        .upsert_cluster_interceptor(&UpsertClusterInterceptorRequest {
            id: "wasm_guard".to_string(),
            extension_id: Some(CanonicalExtensionId::parse("guard").unwrap()),
            version: Some(SemVer::parse("2.0.0").unwrap()),
            wasm_url: Some(format!("{art_base}/v2.wasm")),
            sha256: Some(sha_v2.clone()),
            hooks: vec![DaemonHookKind::BeforeModelRequest],
            priority: Some(50),
            timeout_ms: Some(3000),
            fail_policy: Some(ExtensionFailPolicy::FailOpen),
            enabled: Some(true),
            config: Some(serde_json::json!({})),
            ..Default::default()
        })
        .await
        .unwrap();

    let act2 = create_pinned_session(&client, "node_wasm_gc", &ws, "sess_wasm_2", "two").await;
    wait_for_activation_done(&mut watch, &act2).await;

    // Activation 2 waited for delayed SyncClusterExtensions -> v2 must be downloaded & prewarmed
    assert!(blob_v2.is_file(), "v2.wasm must be cached before act2 runs");
    assert!(
        daemon.control_runner().contains_cached_sha256(&sha_v2),
        "v2.wasm must be prewarmed into RAM LRU cache"
    );
    // CRITICAL: even with max_cached_extension_versions=0 and v2 synced, v1.wasm MUST remain on disk while act1 is active!
    assert!(
        blob_v1.is_file(),
        "in-flight activation pin must protect v1.wasm from GC eviction"
    );

    // Finish Activation 1 -> drops pin; subsequent GC cycle evicts unpinned v1.wasm
    allow_act1_finish.notify_one();
    wait_for_activation_done(&mut watch, &act1).await;
    // Wait briefly for handle_dispatch scope to drop `_interceptor_pin_guard` after complete_activation
    for _ in 0..40 {
        daemon.extension_cache().gc_old_versions();
        if !blob_v1.exists() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
    }
    assert!(
        !blob_v1.exists(),
        "once in-flight activation exits and drops pin, max_cached_versions=0 GC must reclaim v1.wasm"
    );
    assert!(blob_v2.is_file());

    let (_len, hits, _misses) = daemon.control_runner().cache_stats();
    assert!(
        hits >= 2,
        "subsequent WASM interceptor invocations must hit in-memory Component LRU cache (hits={hits})"
    );

    d_cancel.cancel();
    s_cancel.cancel();
}

#[tokio::test]
async fn test_node_interceptor_patch_and_evaluate_permission_hot_reload_without_restart() {
    let manifest_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let editor_wasm = manifest_dir.join(
        "../../extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm",
    );
    if !editor_wasm.exists() {
        return;
    }

    let seen_perm_labels = Arc::new(Mutex::new(Vec::<BTreeMap<String, String>>::new()));
    let seen_perm_labels_hook = seen_perm_labels.clone();
    let app = Router::new().route(
        "/perm",
        post(move |Json(inv): Json<ControlHookInvocation>| {
            let hook_labels = seen_perm_labels_hook.clone();
            async move {
                let p_input: PermissionInterceptInput =
                    serde_json::from_value(inv.payload).unwrap();
                hook_labels.lock().unwrap().push(p_input.session_labels);
                let mode = inv
                    .plugin_config
                    .get("mode")
                    .and_then(|v| v.as_str())
                    .unwrap_or("abstain");
                let decision = match mode {
                    "allow" => PermissionInterceptOutcome::Allow {
                        override_path: None,
                    },
                    "deny" => PermissionInterceptOutcome::Deny {
                        reason: "blocked by hot-reloaded permission interceptor".to_string(),
                    },
                    _ => PermissionInterceptOutcome::Abstain,
                };
                Json(serde_json::json!({ "ok": true, "output": decision }))
            }
        }),
    );
    let hook_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hook_addr = hook_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(hook_listener, app).await;
    });
    let hook_url = format!("http://{hook_addr}/perm");

    let store = SqliteStore::open_in_memory().unwrap();
    let state = ApiServerState::new(store, 5_000);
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

    let tmp = tempfile::tempdir().unwrap();
    let ws = tmp.path().join("ws");
    let outside_dir = tmp.path().join("outside");
    std::fs::create_dir_all(&ws).unwrap();
    std::fs::create_dir_all(&outside_dir).unwrap();
    let outside_file = outside_dir.join("secret.txt");
    std::fs::write(&outside_file, "outside_payload_ok").unwrap();

    let captured_tool_outputs = Arc::new(Mutex::new(Vec::new()));
    struct ReadOutsideBackend {
        outside_file: std::path::PathBuf,
        turn_by_sess: Mutex<BTreeMap<String, usize>>,
        captured: Arc<Mutex<Vec<(String, String)>>>,
    }
    #[async_trait]
    impl ModelBackend for ReadOutsideBackend {
        async fn create_response(
            &self,
            _endpoint: &ModelEndpointConfig,
            request: CreateResponseBody,
        ) -> Result<ResponseResource, CoreError> {
            let sid = request
                .metadata
                .as_ref()
                .and_then(|m| m.get("ragents.session_id"))
                .cloned()
                .unwrap_or_default();
            let step = {
                let mut g = self.turn_by_sess.lock().unwrap();
                let e = g.entry(sid.clone()).or_insert(0);
                let cur = *e;
                *e += 1;
                cur
            };
            if step == 0 {
                return Ok(make_openresponses_resource(
                    &format!("resp_{sid}_0"),
                    "gpt-4.1",
                    vec![Item::FunctionCall {
                        id: None,
                        call_id: format!("call_{sid}"),
                        name: "read".to_string(),
                        arguments: serde_json::json!({
                            "path": self.outside_file.to_string_lossy()
                        })
                        .to_string(),
                        status: None,
                    }],
                    None,
                ));
            }
            let summary = match &request.input {
                Some(Input::Items(items)) => items
                    .iter()
                    .filter_map(|it| match it {
                        Item::FunctionCallOutput { output, .. } => {
                            Some(serde_json::to_string(output).unwrap_or_default())
                        }
                        _ => None,
                    })
                    .collect::<Vec<_>>()
                    .join("\n"),
                _ => String::new(),
            };
            self.captured.lock().unwrap().push((sid.clone(), summary));
            Ok(make_openresponses_resource(
                &format!("resp_{sid}_1"),
                "gpt-4.1",
                vec![Item::assistant_message("done")],
                None,
            ))
        }
    }

    let mut cfg = make_daemon_cfg(
        "node_perm_hr",
        &server_url,
        vec!["gpt-4.1"],
        tmp.path().join("d"),
    );
    cfg.executor_mode = ExecutorMode::InProcess;
    cfg.allowed_workspace_dirs.push(ws.clone());
    let daemon = AgentDaemon::new(cfg).with_model_backend(Arc::new(ReadOutsideBackend {
        outside_file: outside_file.clone(),
        turn_by_sess: Mutex::new(BTreeMap::new()),
        captured: captured_tool_outputs.clone(),
    }));
    let d_cancel = CancellationToken::new();
    daemon.start(d_cancel.clone()).await.unwrap();

    let mut watch = client.watch_events(None, 0).await.unwrap();

    // 1. Patch node extra_interceptors with mode=allow -> reads outside file without PermissionRequested
    client
        .patch_node(
            &NodeId::new("node_perm_hr"),
            PatchNodeRequest {
                mut_spec: Some(NodeMutSpecPatch {
                    extra_interceptors: Some(vec![ClusterInterceptorSpec {
                        id: "perm_dyn".to_string(),
                        driver: ClusterInterceptorDriver::Webhook { endpoint: hook_url },
                        hooks: vec![DaemonHookKind::EvaluatePermission],
                        priority: 10,
                        timeout_ms: 2000,
                        fail_policy: ExtensionFailPolicy::FailClosed,
                        enabled: true,
                        config: serde_json::json!({ "mode": "allow" }),
                    }]),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let act1 = create_pinned_session_with_labels(
        &client,
        "node_perm_hr",
        &ws,
        "sess_perm_allow",
        "read outside",
        BTreeMap::from([("env".to_string(), "sandbox".to_string())]),
    )
    .await;
    wait_for_activation_done(&mut watch, &act1).await;

    // 2. Hot-patch via interceptor_overrides config_patch -> mode=deny
    client
        .patch_node(
            &NodeId::new("node_perm_hr"),
            PatchNodeRequest {
                mut_spec: Some(NodeMutSpecPatch {
                    interceptor_overrides: Some(vec![NodeInterceptorOverride {
                        id: "perm_dyn".to_string(),
                        enabled: None,
                        config_patch: Some(serde_json::json!({ "mode": "deny" })),
                    }]),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let act2 = create_pinned_session(
        &client,
        "node_perm_hr",
        &ws,
        "sess_perm_deny",
        "read outside",
    )
    .await;
    wait_for_activation_done(&mut watch, &act2).await;

    // 3. Hot-unplug node interceptor -> falls back to interactive Ask
    client
        .patch_node(
            &NodeId::new("node_perm_hr"),
            PatchNodeRequest {
                mut_spec: Some(NodeMutSpecPatch {
                    extra_interceptors: Some(vec![]),
                    interceptor_overrides: Some(vec![]),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let act3 = create_pinned_session(
        &client,
        "node_perm_hr",
        &ws,
        "sess_perm_ask",
        "read outside",
    )
    .await;
    let mut saw_perm_ask = false;
    while let Some(Ok(env)) = watch.next().await {
        if env.activation_id.as_ref() == Some(&act3) {
            match env.event {
                SessionEvent::PermissionRequested { request } => {
                    saw_perm_ask = true;
                    client
                        .respond_permission(&act3, request.id, PermissionDecision::Deny)
                        .await
                        .unwrap();
                }
                SessionEvent::ActivationCompleted { .. } => break,
                SessionEvent::ActivationFailed { error, .. } => {
                    panic!("act3 failed: {error}")
                }
                _ => {}
            }
        }
    }
    assert!(
        saw_perm_ask,
        "after unplugging node interceptor, outside read must fall back to PermissionRequested"
    );

    let captured = captured_tool_outputs.lock().unwrap();
    let allow_out = &captured
        .iter()
        .find(|(s, _)| s == "sess_perm_allow")
        .unwrap()
        .1;
    let deny_out = &captured
        .iter()
        .find(|(s, _)| s == "sess_perm_deny")
        .unwrap()
        .1;
    assert!(
        allow_out.contains("outside_payload_ok"),
        "expected allowed read output, got: {allow_out}"
    );
    assert!(
        deny_out.contains("blocked by hot-reloaded permission interceptor"),
        "expected denied read reason, got: {deny_out}"
    );
    assert_eq!(
        seen_perm_labels.lock().unwrap().first(),
        Some(&BTreeMap::from([(
            "env".to_string(),
            "sandbox".to_string()
        )]))
    );

    d_cancel.cancel();
    s_cancel.cancel();
}
