use super::*;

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
            metadata: CreateMetadata::default(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_deny_msg"),
                    workspace_path: ws_root.clone(),
                },
                sources: vec![],
                producer: None,
            },
            mut_spec: SessionMutSpec {
                system_prompt: Some("System".into()),
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                ..Default::default()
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
            metadata: CreateMetadata::default(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_doa"),
                    workspace_path: ws_root,
                },
                sources: vec![],
                producer: None,
            },
            mut_spec: SessionMutSpec {
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                permissions: PermissionPolicyLayer {
                    deny_on_ask: Some(true),
                    ..Default::default()
                },
                ..Default::default()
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
async fn test_node_hot_patch_syncs_live_and_parallel_ceiling_prevents_bypass() {
    let tmp = tempfile::tempdir().unwrap();
    let ws_ok = tmp.path().join("allowed_root/ws_1");
    let ws_escape = std::path::PathBuf::from("/var/outside_escape");
    let secret_dir = tmp.path().join("allowed_root/secret");
    std::fs::create_dir_all(&ws_ok).unwrap();
    std::fs::create_dir_all(&secret_dir).unwrap();

    let mut cfg = make_daemon_cfg(
        "node_hot_ceil",
        "http://127.0.0.1:1",
        vec!["gpt-4.1"],
        tmp.path().join("daemon_tmp"),
    );
    cfg.parallel.enabled = false;
    cfg.parallel.trusted_roots = vec![tmp.path().join("profile_dir")];
    cfg.parallel.security = ParallelSecurityCeiling {
        allowed_workspace_roots: vec![tmp.path().join("allowed_root")],
        enforced_file_read_deny: vec![secret_dir.to_string_lossy().into_owned()],
        enforce_deny_on_ask: Some(true),
        ..Default::default()
    };
    cfg.allowed_workspace_dirs = vec![ws_ok.clone()];
    cfg.default_permissions = PermissionPolicyLayer {
        file_read: Some(RuleSet {
            deny: Some(vec![secret_dir.to_string_lossy().into_owned()]),
            allow: None,
            default: None,
        }),
        deny_on_ask: Some(true),
        ..Default::default()
    };

    let now = Utc::now();
    let mut node = Node {
        metadata: ObjectMeta::new("node_hot_ceil", ResourceVersion::new(1)),
        spec: cfg.to_node_spec(&BTreeMap::new()),
        mut_spec: NodeMutSpec {
            node_prompt_override: Some("Hot Overridden Prompt".to_string()),
            allowed_workspace_dirs: Some(vec![
                ws_ok.to_string_lossy().into_owned(),
                ws_escape.to_string_lossy().into_owned(),
            ]),
            granted_permissions: PermissionPolicyLayer {
                file_read: Some(RuleSet {
                    allow: Some(vec![secret_dir.to_string_lossy().into_owned()]),
                    deny: None,
                    default: Some(DefaultPermissionDecision::Allow),
                }),
                deny_on_ask: Some(false),
                ..Default::default()
            },
            max_cached_extension_versions: Some(7),
            ..Default::default()
        },
        status: NodeStatus {
            phase: NodePhase::Ready,
            hostname: "h".into(),
            os: "linux".into(),
            arch: "x86_64".into(),
            effective_labels: BTreeMap::new(),
            local_models: vec!["gpt-4.1".into()],
            use_cluster_models: true,
            supported_models: vec!["gpt-4.1".into()],
            default_model: Some("gpt-4.1".into()),
            installed_extensions: vec![],
            allowed_workspace_dirs: vec![],
            effective_node_prompt: String::new(),
            effective_permissions: PermissionPolicyLayer::default(),
            effective_taints: vec![],
            max_concurrent_runners: 4,
            max_turns: None,
            max_tool_calls_per_turn: 10,
            max_cached_extension_versions: 3,
            active_runners: 0,
            last_heartbeat_at: now,
            lease_expires_at: now,
        },
    };
    node.status
        .apply_merged_config(&node.metadata, &node.spec, &node.mut_spec, &[], None);

    // ParallelSecurityCeiling blocks remote `allowed_workspace_dirs` escape
    assert!(cfg.validate_workspace_path_for_node(&node, &ws_ok).is_ok());
    assert!(cfg
        .validate_workspace_path_for_node(&node, &ws_escape)
        .is_err());

    let sess = Session {
        metadata: ObjectMeta::new("s_hot", ResourceVersion::new(1)),
        spec: SessionSpec {
            scheduling: SchedulingMode::Pinned {
                node_id: NodeId::new("node_hot_ceil"),
                workspace_path: ws_ok.clone(),
            },
            sources: vec![],
            producer: None,
        },
        mut_spec: SessionMutSpec::default(),
        status: SessionStatus::initial(Some(NodeId::new("node_hot_ceil")), 0),
    };
    let act = Activation {
        metadata: ObjectMeta::new("a_hot", ResourceVersion::new(1)),
        spec: ActivationSpec {
            session_id: SessionId::new("s_hot"),
            submission_kind: SubmissionKind::Normal,
            input: vec![],
            model_override: None,
            tool_policy: QueueToolPolicy::default(),
        },
        mut_spec: ActivationMutSpec::default(),
        status: ActivationStatus::initial_queued(),
    };
    let (rev, perm_snap, _) = cfg
        .merge_for_activation_with_context(&BTreeMap::new(), "", &node, &sess, &act)
        .unwrap();
    assert!(rev
        .prompt_parts
        .node_prompt
        .contains("Hot Overridden Prompt"));
    // Even though remote mut_spec tried to allow secret_dir and set deny_on_ask=false,
    // local ParallelSecurityCeiling keeps secret_dir denied and deny_on_ask=true.
    let eff = &perm_snap.effective_policy;
    assert_eq!(eff.deny_on_ask, Some(true));
    let fr_deny = eff
        .file_read
        .as_ref()
        .and_then(|r| r.deny.as_ref())
        .cloned()
        .unwrap_or_default();
    assert!(fr_deny.iter().any(|d| d.contains("secret")));
}
