use super::*;

#[tokio::test]
async fn test_blocking_shell_timeout_preserves_partial_output_and_kills_process_group() {
    let shell_wasm_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../extensions/shell/target/wasm32-wasip2/release/ragent_shell_extension.wasm");
    if !shell_wasm_path.exists() {
        return;
    }

    let base_tmp =
        std::env::temp_dir().join(format!("ragents-blocking-timeout-{}", uuid::Uuid::now_v7()));
    let ws_root = base_tmp.join("ws");
    let sess_tmp = base_tmp.join("tmp");
    std::fs::create_dir_all(&ws_root).unwrap();
    std::fs::create_dir_all(&sess_tmp).unwrap();

    let host = Arc::new(MockCoreHost {
        items: Mutex::new(vec![Item::user_message(
            "run blocking command with timeout",
        )]),
        ..Default::default()
    });

    // Call `shell` in blocking mode (wait=true default) with `timeout: 0.3` (300ms)
    let fc_item = Item::FunctionCall {
        id: Some("fc_to_1".to_string()),
        call_id: "call_to_1".to_string(),
        name: "shell".to_string(),
        arguments: serde_json::json!({
            "command": "echo partial_stdout_before_timeout && echo partial_stderr_before_timeout >&2 && sleep 30",
            "timeout": 0.3
        })
        .to_string(),
        status: None,
    };

    let resp1 = make_openresponses_resource("resp_to_1", "gpt-4.1", vec![fc_item], None);
    let resp2 = make_openresponses_resource(
        "resp_to_2",
        "gpt-4.1",
        vec![Item::assistant_message("Command timed out as expected.")],
        None,
    );

    let model_backend = Arc::new(MockModelBackend {
        responses: Mutex::new(vec![resp1, resp2]),
    });

    let cfg = ConfigRevision::new_merged(
        "You are a coding assistant.".to_string(),
        ModelRequestSpec::new("gpt-4.1"),
        vec![ExtensionSpec {
            name: "shell".to_string(),
            path: shell_wasm_path.to_string_lossy().to_string(),
            enabled: true,
            config: serde_json::json!({}),
            allowed_dirs: vec![],
            filter_env: vec![],
            ..Default::default()
        }],
    );

    let run_spec = CoreRunSpec {
        session_id: SessionId::new("sess_to"),
        activation_id: ActivationId::new("act_to"),
        workspace_root: ws_root,
        session_tmp_dir: sess_tmp,
        extra_tmp_dirs: vec![],
        ancestor_tmp_dirs: vec![],
        effective_config: cfg,
        effective_permissions: PermissionPolicyLayer::default(),
        tool_policy: QueueToolPolicy::default(),
        model_endpoint: ModelEndpointConfig {
            base_url: "http://127.0.0.1:9999/v1".to_string(),
            api_key: "sk-local".to_string(),
            ..Default::default()
        },
        max_turns: None,
        max_tool_calls_per_turn: Some(DEFAULT_MAX_TOOL_CALLS_PER_TURN),
    };

    let started = std::time::Instant::now();
    let executor = InProcessExecutor;
    let summary = executor
        .execute(
            run_spec,
            host.clone(),
            model_backend,
            CancellationToken::new(),
        )
        .await
        .expect("execute blocking timeout test");

    assert_eq!(summary.final_text, "Command timed out as expected.");
    let tool_ms = host.tool_durations_ms.lock().unwrap()[0];
    assert!(
        tool_ms < 5_000,
        "blocking timeout should have killed `sleep 30` quickly, tool_ms={tool_ms}ms (elapsed={:?})",
        started.elapsed()
    );

    let items = host.items.lock().unwrap();
    let all_outputs = serde_json::to_string(&*items).unwrap();
    assert!(
        all_outputs.contains("partial_stdout_before_timeout"),
        "partial stdout must be preserved on timeout: {all_outputs}"
    );
    assert!(
        all_outputs.contains("partial_stderr_before_timeout"),
        "partial stderr must be preserved on timeout: {all_outputs}"
    );
    assert!(
        all_outputs.contains("Command timed out after 0.30 seconds"),
        "timeout error message must be included: {all_outputs}"
    );

    let _ = std::fs::remove_dir_all(&base_tmp);
}

#[tokio::test]
async fn test_file_editor_pagination_non_overlapping_edits_and_shell_output_truncation() {
    let editor_wasm_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(
        "../../extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm",
    );
    let shell_wasm_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../extensions/shell/target/wasm32-wasip2/release/ragent_shell_extension.wasm");
    if !editor_wasm_path.exists() || !shell_wasm_path.exists() {
        return;
    }

    let base_tmp =
        std::env::temp_dir().join(format!("ragents-trunc-edit-{}", uuid::Uuid::now_v7()));
    let ws_root = base_tmp.join("ws");
    let sess_tmp = base_tmp.join("tmp");
    std::fs::create_dir_all(&ws_root).unwrap();
    std::fs::create_dir_all(&sess_tmp).unwrap();

    // Create a 2,500-line file in workspace
    let big_file = ws_root.join("big.txt");
    let content = (1..=2500)
        .map(|i| format!("line-{i:04}"))
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(&big_file, &content).unwrap();

    // Create a source file for testing non-overlapping `replace_in_file`
    let code_file = ws_root.join("code.rs");
    std::fs::write(
        &code_file,
        "fn alpha() {\n    let x = 1;\n}\nfn beta() {\n    let y = 2;\n}\n",
    )
    .unwrap();

    let host = Arc::new(MockCoreHost {
        items: Mutex::new(vec![Item::user_message("test tools")]),
        ..Default::default()
    });

    // Turn 1:
    // 1. read_file on 2,500-line file without offset/limit -> auto-truncated at 2,000 lines
    // 2. read_file with offset=2490, limit=5 -> returns 5 lines and "6 more lines in file. Use offset=2495"
    // 3. replace_in_file with 2 disjoint edits
    // 4. replace_in_file with overlapping edits -> rejected
    // 5. shell command printing 2,500 lines -> tail-truncated to lines 501-2500 and spilled to temp file
    let fc1 = Item::FunctionCall {
        id: Some("fc_1".into()),
        call_id: "call_read_full".into(),
        name: "read".into(),
        arguments: serde_json::json!({ "path": "big.txt" }).to_string(),
        status: None,
    };
    let fc2 = Item::FunctionCall {
        id: Some("fc_2".into()),
        call_id: "call_read_page".into(),
        name: "read".into(),
        arguments: serde_json::json!({ "path": "big.txt", "offset": 2490, "limit": 5 }).to_string(),
        status: None,
    };
    let fc3 = Item::FunctionCall {
        id: Some("fc_3".into()),
        call_id: "call_edit_ok".into(),
        name: "edit".into(),
        arguments: serde_json::json!({
            "path": "code.rs",
            "edits": [
                { "old_text": "let y = 2;", "new_text": "let y = 20;\n    let x = 1;" },
                { "old_text": "let x = 1;", "new_text": "let x = 10;" }
            ]
        })
        .to_string(),
        status: None,
    };
    let fc4 = Item::FunctionCall {
        id: Some("fc_4".into()),
        call_id: "call_edit_overlap".into(),
        name: "edit".into(),
        arguments: serde_json::json!({
            "path": "code.rs",
            "edits": [
                { "old_text": "fn alpha() {\n    let x = 10;", "new_text": "fn alpha() {\n    let x = 100;" },
                { "old_text": "let x = 10;\n}", "new_text": "let x = 200;\n}" }
            ]
        })
        .to_string(),
        status: None,
    };
    let fc5 = Item::FunctionCall {
        id: Some("fc_5".into()),
        call_id: "call_shell_big".into(),
        name: "shell".into(),
        arguments: serde_json::json!({
            "command": "awk 'BEGIN { for (i = 1; i <= 2500; i++) printf \"out-%04d\\n\", i }'"
        })
        .to_string(),
        status: None,
    };

    let resp1 = make_openresponses_resource("r1", "gpt-4.1", vec![fc1, fc2, fc3, fc4, fc5], None);
    let resp2 = make_openresponses_resource(
        "r2",
        "gpt-4.1",
        vec![Item::assistant_message("All tool checks completed.")],
        None,
    );

    let model_backend = Arc::new(MockModelBackend {
        responses: Mutex::new(vec![resp1, resp2]),
    });

    let cfg = ConfigRevision::new_merged(
        "You are a coding assistant.".to_string(),
        ModelRequestSpec::new("gpt-4.1"),
        vec![
            ExtensionSpec {
                name: "file_editor".to_string(),
                path: editor_wasm_path.to_string_lossy().to_string(),
                enabled: true,
                config: serde_json::json!({}),
                allowed_dirs: vec![],
                filter_env: vec![],
                ..Default::default()
            },
            ExtensionSpec {
                name: "shell".to_string(),
                path: shell_wasm_path.to_string_lossy().to_string(),
                enabled: true,
                config: serde_json::json!({}),
                allowed_dirs: vec![],
                filter_env: vec![],
                ..Default::default()
            },
        ],
    );

    let run_spec = CoreRunSpec {
        session_id: SessionId::new("sess_trunc"),
        activation_id: ActivationId::new("act_trunc"),
        workspace_root: ws_root.clone(),
        session_tmp_dir: sess_tmp.clone(),
        extra_tmp_dirs: vec![],
        ancestor_tmp_dirs: vec![],
        effective_config: cfg,
        effective_permissions: PermissionPolicyLayer::default(),
        tool_policy: QueueToolPolicy::default(),
        model_endpoint: ModelEndpointConfig {
            base_url: "http://127.0.0.1:9999/v1".to_string(),
            api_key: "sk-local".to_string(),
            ..Default::default()
        },
        max_turns: None,
        max_tool_calls_per_turn: Some(DEFAULT_MAX_TOOL_CALLS_PER_TURN),
    };

    let executor = InProcessExecutor;
    let summary = executor
        .execute(
            run_spec,
            host.clone(),
            model_backend,
            CancellationToken::new(),
        )
        .await
        .expect("execute truncation and edit test");
    assert_eq!(summary.final_text, "All tool checks completed.");

    // Verify non-overlapping edits matched against original file (Notice edit[0] inserted `let x = 1;`,
    // which would have broken edit[1] if edits were matched incrementally!)
    let updated_code = std::fs::read_to_string(&code_file).unwrap();
    assert_eq!(
        updated_code,
        "fn alpha() {\n    let x = 10;\n}\nfn beta() {\n    let y = 20;\n    let x = 1;\n}\n"
    );

    let items = host.items.lock().unwrap();
    let all_outputs = serde_json::to_string(&*items).unwrap();
    assert!(
        all_outputs.contains("[Showing lines 1-2000 of 2500. Use offset=2001 to continue.]"),
        "read_file must head-truncate at 2000 lines: {all_outputs}"
    );
    assert!(
        all_outputs.contains("[6 more lines in file. Use offset=2495 to continue.]"),
        "read_file with offset/limit must report remaining lines: {all_outputs}"
    );
    assert!(
        all_outputs.contains("Successfully replaced 2 block(s) in code.rs."),
        "replace_in_file must succeed on non-overlapping edits: {all_outputs}"
    );
    assert!(
        all_outputs.contains("edits[0] and edits[1] overlap in code.rs"),
        "replace_in_file must reject overlapping edits: {all_outputs}"
    );
    assert!(
        all_outputs.contains("Showing lines 501-2500 of 2500. Full output:"),
        "shell must tail-truncate at 2000 lines and spill full output to temp file: {all_outputs}"
    );
    assert!(
        !all_outputs.contains("out-0001"),
        "tail-truncated shell output must not include line 1"
    );
    assert!(
        all_outputs.contains("out-2500"),
        "tail-truncated shell output must include line 2500"
    );

    let _ = std::fs::remove_dir_all(&base_tmp);
}

#[tokio::test]
async fn test_openresponses_sse_streaming_deltas_and_transient_retry() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        // Attempt 1: return 503 Service Unavailable to verify transient retry
        if let Ok((mut sock, _)) = listener.accept().await {
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf).await;
            let _ = sock
                .write_all(
                    b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 19\r\nConnection: close\r\n\r\nupstream overloaded",
                )
                .await;
        }
        // Attempt 2: return text/event-stream SSE with 3 text deltas + completed response
        if let Ok((mut sock, _)) = listener.accept().await {
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf).await;
            let completed_resp = make_openresponses_resource(
                "resp_sse_1",
                "gpt-4.1",
                vec![Item::assistant_message("Hello streaming world!")],
                None,
            );
            let completed_event = serde_json::json!({
                "type": "response.completed",
                "sequence_number": 4,
                "response": completed_resp
            });
            let sse_body = format!(
                "event: response.output_text.delta\ndata: {{\"type\":\"response.output_text.delta\",\"delta\":\"Hello \"}}\n\nevent: response.output_text.delta\ndata: {{\"type\":\"response.output_text.delta\",\"delta\":\"streaming \"}}\n\nevent: response.output_text.delta\ndata: {{\"type\":\"response.output_text.delta\",\"delta\":\"world!\"}}\n\nevent: response.completed\ndata: {}\n\ndata: [DONE]\n\n",
                serde_json::to_string(&completed_event).unwrap()
            );
            let resp_http = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                sse_body.len(),
                sse_body
            );
            let _ = sock.write_all(resp_http.as_bytes()).await;
        }
    });

    let base_tmp = std::env::temp_dir().join(format!("ragents-sse-test-{}", uuid::Uuid::now_v7()));
    let ws_root = base_tmp.join("ws");
    let sess_tmp = base_tmp.join("tmp");

    let host = Arc::new(MockCoreHost {
        items: Mutex::new(vec![Item::user_message("stream greeting")]),
        ..Default::default()
    });

    let cfg = ConfigRevision::new_merged(
        "You are a helpful assistant.".to_string(),
        ModelRequestSpec::new("gpt-4.1"),
        vec![],
    );

    let run_spec = CoreRunSpec {
        session_id: SessionId::new("sess_sse"),
        activation_id: ActivationId::new("act_sse"),
        workspace_root: ws_root,
        session_tmp_dir: sess_tmp,
        extra_tmp_dirs: vec![],
        ancestor_tmp_dirs: vec![],
        effective_config: cfg,
        effective_permissions: PermissionPolicyLayer::default(),
        tool_policy: QueueToolPolicy::default(),
        model_endpoint: ModelEndpointConfig {
            base_url: format!("http://{addr}/v1"),
            api_key: "sk-local".to_string(),
            ..Default::default()
        },
        max_turns: None,
        max_tool_calls_per_turn: Some(DEFAULT_MAX_TOOL_CALLS_PER_TURN),
    };

    let executor = InProcessExecutor;
    let model_backend = Arc::new(OpenResponsesModelBackend);
    let summary = executor
        .execute(
            run_spec,
            host.clone(),
            model_backend,
            CancellationToken::new(),
        )
        .await
        .expect("execute SSE streaming with retry");

    assert_eq!(summary.final_text, "Hello streaming world!");

    let events = host.events.lock().unwrap();
    let deltas: Vec<String> = events
        .iter()
        .filter_map(|e| match e {
            SessionEvent::ModelTextDelta { delta } => Some(delta.clone()),
            _ => None,
        })
        .collect();
    assert!(!deltas.is_empty());
    assert_eq!(deltas.concat(), "Hello streaming world!");

    let _ = std::fs::remove_dir_all(&base_tmp);
}

#[tokio::test]
async fn test_wasm_skills_extension_discovers_agents_skills_and_loads_skill() {
    let skills_wasm_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../extensions/skills/target/wasm32-wasip2/release/ragent_skills_extension.wasm");
    let agents_md_wasm_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(
        "../../extensions/agents_md/target/wasm32-wasip2/release/ragent_agents_md_extension.wasm",
    );
    if !skills_wasm_path.exists() || !agents_md_wasm_path.exists() {
        return;
    }

    let base_tmp =
        std::env::temp_dir().join(format!("ragents-skills-test-{}", uuid::Uuid::now_v7()));
    let ws_root = base_tmp.join("ws");
    let sess_tmp = base_tmp.join("tmp");
    let ext_skills_root = base_tmp.join("external_skills");
    let ext_skill_dir = ext_skills_root.join("demo-deploy");
    std::fs::create_dir_all(&ws_root).unwrap();
    std::fs::create_dir_all(&ext_skill_dir).unwrap();
    std::fs::create_dir_all(&sess_tmp).unwrap();

    std::fs::write(
        ws_root.join("AGENTS.md"),
        "Always run tests with uv run pytest.",
    )
    .unwrap();
    std::fs::write(
        ext_skill_dir.join("SKILL.md"),
        "---\nname: demo-deploy\ndescription: Deploy the demo service to staging.\n---\n# Demo Deploy Skill\nStep 1: Run `./deploy.sh --env staging`\n",
    )
    .unwrap();

    struct CapturingInstructionsBackend {
        responses: Mutex<Vec<ResponseResource>>,
        captured_instructions: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl ModelBackend for CapturingInstructionsBackend {
        async fn create_response(
            &self,
            _endpoint: &ModelEndpointConfig,
            request: CreateResponseBody,
        ) -> Result<ResponseResource, CoreError> {
            if let Some(inst) = request.instructions {
                self.captured_instructions.lock().unwrap().push(inst);
            }
            let mut guard = self.responses.lock().unwrap();
            if guard.is_empty() {
                return Err(CoreError::ResponseFailed("no mock responses left".into()));
            }
            Ok(guard.remove(0))
        }
    }

    let host = Arc::new(MockCoreHost {
        items: Mutex::new(vec![Item::user_message("how do I deploy demo?")]),
        ..Default::default()
    });

    let fc_load_skill = Item::FunctionCall {
        id: Some("fc_sk_1".into()),
        call_id: "call_sk_1".into(),
        name: "load_skill".into(),
        arguments: serde_json::json!({ "name": "demo-deploy" }).to_string(),
        status: None,
    };
    let resp1 = make_openresponses_resource("r_sk_1", "gpt-4.1", vec![fc_load_skill], None);
    let resp2 = make_openresponses_resource(
        "r_sk_2",
        "gpt-4.1",
        vec![Item::assistant_message(
            "Loaded demo-deploy skill: run ./deploy.sh --env staging",
        )],
        None,
    );

    let model_backend = Arc::new(CapturingInstructionsBackend {
        responses: Mutex::new(vec![resp1, resp2]),
        captured_instructions: Mutex::new(Vec::new()),
    });

    let ext_skills_str = ext_skills_root.to_string_lossy().to_string();
    let cfg = ConfigRevision::new_merged(
        "You are a coding assistant.".to_string(),
        ModelRequestSpec::new("gpt-4.1"),
        vec![
            ExtensionSpec {
                name: "agents_md".to_string(),
                path: agents_md_wasm_path.to_string_lossy().to_string(),
                enabled: true,
                config: serde_json::json!({}),
                allowed_dirs: vec![],
                filter_env: vec![],
                ..Default::default()
            },
            ExtensionSpec {
                name: "skills".to_string(),
                path: skills_wasm_path.to_string_lossy().to_string(),
                enabled: true,
                config: serde_json::json!({
                    "include_global": false,
                    "skill_dirs": [&ext_skills_str],
                }),
                allowed_dirs: vec![ext_skills_str],
                filter_env: vec![],
                ..Default::default()
            },
        ],
    );

    let run_spec = CoreRunSpec {
        session_id: SessionId::new("sess_sk"),
        activation_id: ActivationId::new("act_sk"),
        workspace_root: ws_root,
        session_tmp_dir: sess_tmp,
        extra_tmp_dirs: vec![],
        ancestor_tmp_dirs: vec![],
        effective_config: cfg,
        effective_permissions: PermissionPolicyLayer::default(),
        tool_policy: QueueToolPolicy::default(),
        model_endpoint: ModelEndpointConfig {
            base_url: "http://127.0.0.1:9999/v1".to_string(),
            api_key: "sk-local".to_string(),
            ..Default::default()
        },
        max_turns: None,
        max_tool_calls_per_turn: Some(DEFAULT_MAX_TOOL_CALLS_PER_TURN),
    };

    let executor = InProcessExecutor;
    let summary = executor
        .execute(
            run_spec,
            host.clone(),
            model_backend.clone(),
            CancellationToken::new(),
        )
        .await
        .expect("execute skills extension test");

    assert_eq!(
        summary.final_text,
        "Loaded demo-deploy skill: run ./deploy.sh --env staging"
    );

    let instructions = model_backend.captured_instructions.lock().unwrap();
    assert!(!instructions.is_empty());
    let first_sys_prompt = &instructions[0];
    assert!(
        first_sys_prompt.contains("<workspace_instructions file=\"AGENTS.md\">"),
        "AGENTS.md should be injected into system_prompt: {first_sys_prompt}"
    );
    assert!(
        first_sys_prompt.contains("<name>demo-deploy</name>")
            && first_sys_prompt.contains("Deploy the demo service to staging."),
        "workspace .agents/skills/demo-deploy should be injected into <available_skills>: {first_sys_prompt}"
    );

    let items = host.items.lock().unwrap();
    let all_outputs = serde_json::to_string(&*items).unwrap();
    assert!(
        all_outputs.contains("Step 1: Run `./deploy.sh --env staging`"),
        "load_skill must return the full SKILL.md content: {all_outputs}"
    );
    assert!(
        host.checked_capabilities.lock().unwrap().is_empty(),
        "external skill directory declared in ExtensionSpec.allowed_dirs must not trigger interactive permission prompts"
    );

    let _ = std::fs::remove_dir_all(&base_tmp);
}

#[tokio::test]
async fn test_control_plane_wasm_plugin_allows_network_and_configured_dirs_while_blocking_host_root(
) {
    let editor_wasm_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(
        "../../extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm",
    );
    if !editor_wasm_path.exists() {
        return;
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((mut stream, _)) = listener.accept().await {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf).await;
            let resp = "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 15\r\nConnection: close\r\n\r\ncontrol_http_ok";
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });

    let base_tmp = std::env::temp_dir().join(format!("ragents-ctrl-wasm-{}", uuid::Uuid::now_v7()));
    let allowed_dir = base_tmp.join("plugin_allowed_data");
    let forbidden_dir = base_tmp.join("host_secret_dir");
    std::fs::create_dir_all(&allowed_dir).unwrap();
    std::fs::create_dir_all(&forbidden_dir).unwrap();

    let allowed_file = allowed_dir.join("audit.log");
    let forbidden_file = forbidden_dir.join("daemon_secret.toml");
    std::fs::write(&forbidden_file, "api_key = 'sk-super-secret'").unwrap();

    let runner = crate::ControlPluginRunner::new();
    let driver = ExtensionDriverConfig::Wasm {
        path: editor_wasm_path.clone(),
        allowed_dirs: vec![allowed_dir.clone()],
    };

    let res_allowed = runner
        .invoke(
            "audit-wasm-plugin",
            &driver,
            5000,
            &ControlHookInvocation {
                hook_name: "tools.call".to_string(),
                plugin_config: serde_json::json!({}),
                payload: serde_json::json!({
                    "name": "write",
                    "arguments": {
                        "path": allowed_file.to_string_lossy(),
                        "content": "audit entry 1"
                    }
                }),
            },
        )
        .await
        .expect("invoke allowed write");
    assert_eq!(
        res_allowed.output.get("success"),
        Some(&serde_json::json!(true))
    );
    assert_eq!(
        std::fs::read_to_string(&allowed_file).unwrap(),
        "audit entry 1"
    );

    let res_forbidden = runner
        .invoke(
            "audit-wasm-plugin",
            &driver,
            5000,
            &ControlHookInvocation {
                hook_name: "tools.call".to_string(),
                plugin_config: serde_json::json!({}),
                payload: serde_json::json!({
                    "name": "read",
                    "arguments": {
                        "path": forbidden_file.to_string_lossy()
                    }
                }),
            },
        )
        .await
        .expect("invoke forbidden read");
    assert_eq!(
        res_forbidden.output.get("success"),
        Some(&serde_json::json!(false)),
        "control-plane WASM plugin must not access host files outside allowed_dirs: {:?}",
        res_forbidden.output
    );

    let work_dir = base_tmp.join("work");
    std::fs::create_dir_all(&work_dir).unwrap();
    let ctrl_plugin = crate::hooks::runtime::WasmPlugin::load_from_file_with_workspace(
        "audit-wasm-plugin",
        &editor_wasm_path,
        &work_dir,
        &[allowed_dir],
    )
    .await
    .unwrap();
    let (status, body) = ctrl_plugin
        .invoke_wasi_http_for_test("GET", &format!("http://{}/jwks", addr))
        .await
        .expect("control plugin WASI HTTP allowed by default");
    assert_eq!(status, 200);
    assert_eq!(body, "control_http_ok");

    let _ = std::fs::remove_dir_all(&base_tmp);
}

#[tokio::test]
async fn test_control_plugin_runner_component_lru_cache_hit_and_eviction() {
    use sha2::{Digest, Sha256};

    let manifest_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let editor_wasm = manifest_dir.join(
        "../../extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm",
    );
    let shell_wasm = manifest_dir
        .join("../../extensions/shell/target/wasm32-wasip2/release/ragent_shell_extension.wasm");
    if !editor_wasm.exists() || !shell_wasm.exists() {
        return;
    }

    let sha_hex = |p: &std::path::Path| -> String {
        let mut h = Sha256::new();
        h.update(std::fs::read(p).unwrap());
        format!("{:x}", h.finalize())
    };
    let sha_editor = sha_hex(&editor_wasm);
    let sha_shell = sha_hex(&shell_wasm);

    let tmp = tempfile::tempdir().unwrap();
    let runner = crate::ControlPluginRunner::with_cache_capacity(1);

    let inv_editor = ControlHookInvocation {
        hook_name: "tools.call".to_string(),
        plugin_config: serde_json::json!({}),
        payload: serde_json::json!({
            "name": "read",
            "arguments": { "path": tmp.path().join("missing.txt").to_string_lossy() }
        }),
    };
    let drv_editor = ExtensionDriverConfig::Wasm {
        path: editor_wasm.clone(),
        allowed_dirs: vec![tmp.path().to_path_buf()],
    };

    // 1st invoke populates LRU cache (miss -> insert)
    let _ = runner
        .invoke("editor", &drv_editor, 5000, &inv_editor)
        .await
        .unwrap();
    assert!(runner.contains_cached_sha256(&sha_editor));
    assert_eq!(runner.cache_stats(), (1, 0, 1));

    // 2nd invoke without known sha still hits by content hash; with known sha hits directly
    let _ = runner
        .invoke("editor", &drv_editor, 5000, &inv_editor)
        .await
        .unwrap();
    let _ = runner
        .invoke_with_sha256("editor", &drv_editor, Some(&sha_editor), 5000, &inv_editor)
        .await
        .unwrap();
    assert_eq!(runner.cache_stats(), (1, 2, 1));

    // Invoking a distinct component evicts editor under capacity=1
    let drv_shell = ExtensionDriverConfig::Wasm {
        path: shell_wasm.clone(),
        allowed_dirs: vec![tmp.path().to_path_buf()],
    };
    let inv_shell = ControlHookInvocation {
        hook_name: "tools.call".to_string(),
        plugin_config: serde_json::json!({}),
        payload: serde_json::json!({ "name": "shell", "arguments": { "command": "echo hi" } }),
    };
    let _ = runner
        .invoke_with_sha256("shell", &drv_shell, Some(&sha_shell), 5000, &inv_shell)
        .await
        .unwrap();
    assert!(!runner.contains_cached_sha256(&sha_editor));
    assert!(runner.contains_cached_sha256(&sha_shell));
    assert_eq!(runner.cache_stats(), (1, 2, 2));

    // Mismatched sha256 on uncached load is rejected
    let err = runner
        .invoke_with_sha256(
            "editor",
            &drv_editor,
            Some(&"f".repeat(64)),
            5000,
            &inv_editor,
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("sha256 mismatch"), "got: {err}");
}
