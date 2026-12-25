use super::*;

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
