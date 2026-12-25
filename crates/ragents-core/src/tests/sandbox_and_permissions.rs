use super::*;

#[test]
fn test_setuid_and_system_bin_per_command_sandbox_authorization() {
    use crate::sandbox::{
        build_macos_seatbelt_profile, canonicalize_or_normalize, is_setuid_or_setgid_binary,
        normalize_violation_to_request_dir, SandboxMode, SandboxState,
    };
    use std::path::{Path, PathBuf};

    let norm_bin_sh = normalize_violation_to_request_dir(Path::new("/bin/sh"));
    assert_ne!(
        norm_bin_sh,
        PathBuf::from("/bin"),
        "/bin/sh must not be collapsed to /bin"
    );

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let base_tmp =
            std::env::temp_dir().join(format!("ragents-setuid-test-{}", uuid::Uuid::now_v7()));
        let ws_root = base_tmp.join("ws");
        let sess_tmp = base_tmp.join("tmp");
        let custom_bin_dir = base_tmp.join("custom_bin");
        std::fs::create_dir_all(&ws_root).unwrap();
        std::fs::create_dir_all(&sess_tmp).unwrap();
        std::fs::create_dir_all(&custom_bin_dir).unwrap();

        let fake_setuid_bin = custom_bin_dir.join("my_ps");
        std::fs::write(&fake_setuid_bin, b"#!/bin/sh\necho ok\n").unwrap();
        std::fs::set_permissions(&fake_setuid_bin, std::fs::Permissions::from_mode(0o4755))
            .unwrap();

        assert!(is_setuid_or_setgid_binary(&fake_setuid_bin));

        let req_path = normalize_violation_to_request_dir(&fake_setuid_bin);
        assert_eq!(
            req_path,
            canonicalize_or_normalize(&fake_setuid_bin),
            "setuid binary must be authorized as an individual file, never collapsed to parent dir"
        );

        let sandbox = SandboxState::from_policy(
            SandboxMode::Auto,
            &ws_root,
            &sess_tmp,
            &PermissionPolicyLayer::default(),
        );

        // Allowing the parent directory must NOT satisfy a setuid binary check
        sandbox.allow_readable_path(&custom_bin_dir);
        assert!(
            !sandbox.is_path_readable(&fake_setuid_bin),
            "parent directory grant must not unlock setuid binary without explicit per-binary approval"
        );

        let profile_before = build_macos_seatbelt_profile(
            &[ws_root.clone()],
            &[],
            &[],
            &[custom_bin_dir.clone()],
            true,
            "TAG_SETUID",
        );
        assert!(
            !profile_before.contains("with no-sandbox"),
            "directory grant must never emit (with no-sandbox): {profile_before}"
        );

        // Explicitly approving the setuid binary unlocks both read and process-exec (with no-sandbox)
        sandbox.allow_readable_path(&fake_setuid_bin);
        assert!(sandbox.is_path_readable(&fake_setuid_bin));

        let profile_after = build_macos_seatbelt_profile(
            &[ws_root.clone()],
            &[],
            &[],
            &[custom_bin_dir.clone(), fake_setuid_bin.clone()],
            true,
            "TAG_SETUID",
        );
        let canon_bin = canonicalize_or_normalize(&fake_setuid_bin);
        let expected_rule = format!(
            "(allow process-exec (with no-sandbox) (literal \"{}\"))",
            canon_bin.display()
        );
        assert!(
            profile_after.contains(&expected_rule),
            "expected seatbelt profile to contain `{expected_rule}`, got:\n{profile_after}"
        );

        let _ = std::fs::remove_dir_all(&base_tmp);
    }
}

#[tokio::test]
async fn test_extension_filter_env_strips_secrets_from_session_execution() {
    assert!(crate::sandbox::env_key_matches_glob(
        "MY_EXT_*",
        "MY_EXT_SECRET_KEY"
    ));
    assert!(crate::sandbox::env_key_matches_glob(
        "*_API_TOKEN",
        "FOO_API_TOKEN"
    ));
    assert!(!crate::sandbox::env_key_matches_glob(
        "MY_EXT_*",
        "OTHER_SECRET"
    ));

    std::env::set_var("RAGENTS_TEST_EXT_SECRET", "top_secret_val_1");
    std::env::set_var("RAGENTS_TEST_GLOB_KEY", "top_secret_val_2");
    std::env::set_var("RAGENTS_TEST_PUBLIC_VAR", "visible_val");

    let tmp = tempfile::tempdir().expect("tempdir");
    let cfg = ConfigRevision::new_merged(
        "sys".to_string(),
        ModelRequestSpec::new("gpt-4.1"),
        vec![ExtensionSpec {
            name: "shell".to_string(),
            path: String::new(),
            enabled: true,
            config: serde_json::json!({}),
            allowed_dirs: vec![],
            filter_env: vec![
                "RAGENTS_TEST_EXT_SECRET".to_string(),
                "RAGENTS_TEST_GLOB_*".to_string(),
            ],
            ..Default::default()
        }],
    );
    let run_spec = CoreRunSpec {
        session_id: SessionId::new("sess_env_filter"),
        activation_id: ActivationId::new("act_env_filter"),
        workspace_root: tmp.path().to_path_buf(),
        session_tmp_dir: tmp.path().join("tmp"),
        extra_tmp_dirs: vec![],
        ancestor_tmp_dirs: vec![],
        effective_config: cfg,
        effective_permissions: PermissionPolicyLayer::default(),
        tool_policy: QueueToolPolicy::default(),
        model_endpoint: ModelEndpointConfig::default(),
        max_turns: None,
        max_tool_calls_per_turn: Some(DEFAULT_MAX_TOOL_CALLS_PER_TURN),
    };
    let sandbox = crate::sandbox::SandboxState::from_run_spec(&run_spec);
    let out = sandbox
        .execute_command(
            tmp.path(),
            "printf 'SEC=%s|GLOB=%s|PUB=%s' \"$RAGENTS_TEST_EXT_SECRET\" \"$RAGENTS_TEST_GLOB_KEY\" \"$RAGENTS_TEST_PUBLIC_VAR\"",
            5000,
        )
        .await;
    assert_eq!(out.exit_code, 0);
    assert_eq!(out.stdout, "SEC=|GLOB=|PUB=visible_val");
}

#[test]
fn test_linux_bwrap_rofs_and_multilevel_nonexistent_violation_extraction() {
    use crate::sandbox::{
        canonicalize_or_normalize, normalize_violation_to_request_dir, SandboxMode, SandboxState,
    };

    let tmp = tempfile::tempdir().expect("tempdir");
    let ws_root = tmp.path().join("ws");
    let sess_tmp = tmp.path().join("tmp");
    let ext_existing = tmp.path().join("models");
    let ext_already_writable = tmp.path().join("writable_ext");
    std::fs::create_dir_all(&ws_root).unwrap();
    std::fs::create_dir_all(&sess_tmp).unwrap();
    std::fs::create_dir_all(&ext_existing).unwrap();
    std::fs::create_dir_all(&ext_already_writable).unwrap();

    // Multi-level non-existent path inside an existing safe directory resolves to the closest existing safe ancestor
    let deep_missing = ext_existing.join("sub_a").join("sub_b").join("ckpt.bin");
    assert_eq!(
        normalize_violation_to_request_dir(&deep_missing),
        canonicalize_or_normalize(&ext_existing)
    );

    let mut policy = PermissionPolicyLayer::default();
    policy.file_write = Some(RuleSet {
        deny: None,
        allow: Some(vec![
            ".".to_string(),
            ext_already_writable.to_string_lossy().to_string(),
        ]),
        default: Some(DefaultPermissionDecision::Ask),
    });
    let sandbox = SandboxState::from_policy(SandboxMode::Auto, &ws_root, &sess_tmp, &policy);

    let missing_file_en = ext_existing.join("out_en.txt");
    let missing_dir_zh = ext_existing.join("new_dir_zh");
    let missing_touch_zh = ext_existing.join("sub_a").join("touch_zh.txt");
    let writable_file = ext_already_writable.join("ok.txt");

    let combined_stderr = format!(
        "cp: cannot create regular file '{}': Read-only file system\n\
         mkdir: 无法创建目录 “{}”: 只读文件系统\n\
         touch: 无法 touch '{}': 只读文件系统\n\
         touch: cannot touch '{}': Read-only file system\n",
        missing_file_en.display(),
        missing_dir_zh.display(),
        missing_touch_zh.display(),
        writable_file.display(),
    );

    let violations = sandbox.extract_violations_from_output(&combined_stderr);
    assert_eq!(
        violations.len(),
        1,
        "all three non-writable ROFS paths under ext_existing collapse to 1 FileWrite violation and skip writable_ext; got: {violations:?}"
    );
    assert_eq!(
        violations[0].capability,
        CapabilityRequest::FileWrite {
            path: canonicalize_or_normalize(&ext_existing)
        }
    );
    assert_eq!(violations[0].operation, "file-write");
}

#[tokio::test]
async fn test_permissions_extension_prompt_and_end_to_end_allow_and_deny() {
    let perms_wasm = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(
        "../../extensions/permissions/target/wasm32-wasip2/release/ragent_permissions_extension.wasm",
    );
    let file_editor_wasm = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(
        "../../extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm",
    );
    if !perms_wasm.exists() || !file_editor_wasm.exists() {
        return;
    }

    struct DenyAwareHost {
        items: Mutex<Vec<Item>>,
        events: Mutex<Vec<SessionEvent>>,
        checked: Mutex<
            Vec<(
                Option<String>,
                CapabilityRequest,
                Option<std::path::PathBuf>,
                Option<String>,
            )>,
        >,
        deny_substring: String,
    }

    #[async_trait]
    impl CoreHost for DenyAwareHost {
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
            _call_id: &str,
            _tool_name: &str,
            _success: bool,
            _duration_ms: u64,
            items: Vec<Item>,
        ) -> Result<BatchSeq, CoreError> {
            self.items.lock().unwrap().extend(items);
            Ok(BatchSeq::new(2))
        }

        async fn emit_event(
            &self,
            _turn_id: Option<TurnId>,
            event: SessionEvent,
        ) -> Result<(), CoreError> {
            self.events.lock().unwrap().push(event);
            Ok(())
        }

        async fn check_permission(
            &self,
            extension_id: Option<&str>,
            capability: CapabilityRequest,
            reason: Option<String>,
        ) -> Result<PermissionOutcome, CoreError> {
            self.check_permission_with_original_path(extension_id, capability, None, reason)
                .await
        }

        async fn check_permission_with_original_path(
            &self,
            extension_id: Option<&str>,
            capability: CapabilityRequest,
            original_path: Option<std::path::PathBuf>,
            reason: Option<String>,
        ) -> Result<PermissionOutcome, CoreError> {
            self.checked.lock().unwrap().push((
                extension_id.map(str::to_string),
                capability.clone(),
                original_path,
                reason,
            ));
            let target_str = capability
                .path()
                .map(|p| p.to_string_lossy().to_string())
                .unwrap_or_default();
            if target_str.contains(&self.deny_substring) {
                return Ok(PermissionOutcome::Denied {
                    reason: "Denied by user interaction".to_string(),
                });
            }
            Ok(PermissionOutcome::allowed_with(capability, true))
        }
    }

    let tmp = tempfile::tempdir().expect("tempdir");
    let ws_root = tmp.path().join("ws");
    let ext_dir = tmp.path().join("external_models");
    let ext_work_dir = tmp.path().join("external_cmd_dir");
    let denied_dir = tmp.path().join("forbidden_zone");
    std::fs::create_dir_all(&ws_root).unwrap();
    std::fs::create_dir_all(&ext_dir).unwrap();
    std::fs::create_dir_all(&ext_work_dir).unwrap();
    std::fs::create_dir_all(&denied_dir).unwrap();

    let host = Arc::new(DenyAwareHost {
        items: Mutex::new(vec![Item::user_message(
            "Request external permissions and write a file",
        )]),
        events: Mutex::new(vec![]),
        checked: Mutex::new(vec![]),
        deny_substring: "forbidden_zone".to_string(),
    });

    let target_file = ext_dir.join("approved.txt");
    let resp1 = make_openresponses_resource(
        "resp_p1",
        "gpt-4.1",
        vec![
            Item::FunctionCall {
                id: Some("fc_p1".to_string()),
                call_id: "call_p1".to_string(),
                name: "request_permission".to_string(),
                arguments: serde_json::json!({
                    "capability": "file_write",
                    "target": ext_dir.to_string_lossy(),
                    "reason": "Need write access to external_models"
                })
                .to_string(),
                status: None,
            },
            Item::FunctionCall {
                id: Some("fc_p2".to_string()),
                call_id: "call_p2".to_string(),
                name: "request_permission".to_string(),
                arguments: serde_json::json!({
                    "capability": "command_work_dir",
                    "target": ext_work_dir.to_string_lossy(),
                    "reason": "Need command work dir outside workspace"
                })
                .to_string(),
                status: None,
            },
            Item::FunctionCall {
                id: Some("fc_p2_http".to_string()),
                call_id: "call_p2_http".to_string(),
                name: "request_permission".to_string(),
                arguments: serde_json::json!({
                    "capability": "http",
                    "target": "https://huggingface.co/models",
                    "reason": "Should be rejected since HTTP is passive-only"
                })
                .to_string(),
                status: None,
            },
            Item::FunctionCall {
                id: Some("fc_p3".to_string()),
                call_id: "call_p3".to_string(),
                name: "request_permission".to_string(),
                arguments: serde_json::json!({
                    "capability": "file_write",
                    "target": denied_dir.to_string_lossy(),
                    "reason": "Testing denial path"
                })
                .to_string(),
                status: None,
            },
        ],
        None,
    );
    let resp2 = make_openresponses_resource(
        "resp_p2",
        "gpt-4.1",
        vec![Item::FunctionCall {
            id: Some("fc_w1".to_string()),
            call_id: "call_w1".to_string(),
            name: "write".to_string(),
            arguments: serde_json::json!({
                "path": target_file.to_string_lossy(),
                "content": "unlocked via request_permission"
            })
            .to_string(),
            status: None,
        }],
        None,
    );
    let resp3 = make_openresponses_resource(
        "resp_p3",
        "gpt-4.1",
        vec![Item::assistant_message("Done.")],
        None,
    );

    let captured_requests = Arc::new(Mutex::new(Vec::<CreateResponseBody>::new()));
    struct CapturingModelBackend {
        responses: Mutex<Vec<ResponseResource>>,
        captured: Arc<Mutex<Vec<CreateResponseBody>>>,
    }
    #[async_trait]
    impl ModelBackend for CapturingModelBackend {
        async fn create_response(
            &self,
            _endpoint: &ModelEndpointConfig,
            request: CreateResponseBody,
        ) -> Result<ResponseResource, CoreError> {
            self.captured.lock().unwrap().push(request);
            let mut guard = self.responses.lock().unwrap();
            Ok(guard.remove(0))
        }
    }

    let model_backend = Arc::new(CapturingModelBackend {
        responses: Mutex::new(vec![resp1, resp2, resp3]),
        captured: captured_requests.clone(),
    });

    let cfg = ConfigRevision::new_merged(
        "Base prompt.".to_string(),
        ModelRequestSpec::new("gpt-4.1"),
        vec![
            ExtensionSpec {
                name: "permissions".to_string(),
                path: perms_wasm.to_string_lossy().to_string(),
                enabled: true,
                config: serde_json::json!({}),
                allowed_dirs: vec![],
                filter_env: vec![],
                ..Default::default()
            },
            ExtensionSpec {
                name: "file_editor".to_string(),
                path: file_editor_wasm.to_string_lossy().to_string(),
                enabled: true,
                config: serde_json::json!({}),
                allowed_dirs: vec![],
                filter_env: vec![],
                ..Default::default()
            },
        ],
    );

    let run_spec = CoreRunSpec {
        session_id: SessionId::new("sess_perm_ext"),
        activation_id: ActivationId::new("act_perm_ext"),
        workspace_root: ws_root,
        session_tmp_dir: tmp.path().join("tmp"),
        extra_tmp_dirs: vec![],
        ancestor_tmp_dirs: vec![],
        effective_config: cfg,
        effective_permissions: PermissionPolicyLayer::default(),
        tool_policy: QueueToolPolicy::default(),
        model_endpoint: ModelEndpointConfig {
            base_url: "http://127.0.0.1:9999/v1".to_string(),
            api_key: "sk-test".to_string(),
            ..Default::default()
        },
        max_turns: Some(5),
        max_tool_calls_per_turn: Some(DEFAULT_MAX_TOOL_CALLS_PER_TURN),
    };

    let summary = SubprocessExecutor::default()
        .execute(
            run_spec,
            host.clone(),
            model_backend,
            CancellationToken::new(),
        )
        .await
        .expect("subprocess executor should succeed");
    assert_eq!(summary.final_text, "Done.");

    // 1. `<permission_guidance>` must be present in the instructions sent to the model,
    // without promoting proactive HTTP requests.
    let reqs = captured_requests.lock().unwrap();
    let instr = reqs[0].instructions.as_deref().unwrap_or("");
    assert!(
        instr.contains("<permission_guidance>") && instr.contains("request_permission"),
        "expected <permission_guidance> in instructions: {instr}"
    );
    assert!(
        !instr.contains("HTTP hosts"),
        "permission_guidance should not advertise proactive HTTP host requests: {instr}"
    );

    // 2. Host received exactly 3 permission checks (all from `permissions` extension);
    // `file_editor` did NOT trigger a duplicate check because `sandbox_state` synced in worker,
    // and `capability: "http"` was rejected at the host boundary without prompting CoreHost!
    let checks = host.checked.lock().unwrap();
    assert_eq!(checks.len(), 3, "checks: {checks:?}");
    assert_eq!(checks[0].0.as_deref(), Some("permissions"));
    assert_eq!(
        checks[1].1,
        CapabilityRequest::CommandWorkDir {
            work_dir: crate::sandbox::canonicalize_or_normalize(&ext_work_dir),
        }
    );
    assert_eq!(
        checks[1].2,
        Some(crate::sandbox::canonicalize_or_normalize(&ext_work_dir))
    );

    // 3. Verify tool outputs include GRANTED, unsupported capability rejection for http,
    // [PERMISSION_DENIED], and written file exists
    let items_json = serde_json::to_string(&*host.items.lock().unwrap()).unwrap();
    assert!(items_json.contains("Permission GRANTED"), "{items_json}");
    assert!(
        items_json.contains("unsupported capability 'http'"),
        "{items_json}"
    );
    assert!(items_json.contains("[PERMISSION_DENIED]"), "{items_json}");
    assert_eq!(
        std::fs::read_to_string(&target_file).unwrap(),
        "unlocked via request_permission"
    );
}

#[tokio::test]
async fn test_permissions_extension_omits_tool_and_guidance_when_unrestricted() {
    let perms_wasm = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(
        "../../extensions/permissions/target/wasm32-wasip2/release/ragent_permissions_extension.wasm",
    );
    let file_editor_wasm = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(
        "../../extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm",
    );
    if !perms_wasm.exists() || !file_editor_wasm.exists() {
        return;
    }

    struct CaptureHost {
        items: Mutex<Vec<Item>>,
        reported_tools: Mutex<Vec<Vec<String>>>,
        reported_prompts: Mutex<Vec<std::collections::BTreeMap<String, String>>>,
    }

    #[async_trait]
    impl CoreHost for CaptureHost {
        async fn load_effective_context(&self) -> Result<Vec<Item>, CoreError> {
            Ok(self.items.lock().unwrap().clone())
        }

        async fn report_prepared_config(
            &self,
            extension_prompts: std::collections::BTreeMap<String, String>,
            effective_tools: Vec<String>,
        ) -> Result<(), CoreError> {
            self.reported_prompts
                .lock()
                .unwrap()
                .push(extension_prompts);
            self.reported_tools.lock().unwrap().push(effective_tools);
            Ok(())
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
            _call_id: &str,
            _tool_name: &str,
            _success: bool,
            _duration_ms: u64,
            items: Vec<Item>,
        ) -> Result<BatchSeq, CoreError> {
            self.items.lock().unwrap().extend(items);
            Ok(BatchSeq::new(2))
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
    }

    struct StaticBackend {
        captured: Arc<Mutex<Vec<CreateResponseBody>>>,
    }

    #[async_trait]
    impl ModelBackend for StaticBackend {
        async fn create_response(
            &self,
            _endpoint: &ModelEndpointConfig,
            request: CreateResponseBody,
        ) -> Result<ResponseResource, CoreError> {
            self.captured.lock().unwrap().push(request);
            Ok(make_openresponses_resource(
                "resp_unrestricted",
                "gpt-4.1",
                vec![Item::assistant_message("All open.")],
                None,
            ))
        }
    }

    let tmp = tempfile::tempdir().expect("tempdir");
    let ws_root = tmp.path().join("ws");
    std::fs::create_dir_all(&ws_root).unwrap();

    let host = Arc::new(CaptureHost {
        items: Mutex::new(vec![Item::user_message("Hello")]),
        reported_tools: Mutex::new(vec![]),
        reported_prompts: Mutex::new(vec![]),
    });
    let captured_requests = Arc::new(Mutex::new(Vec::<CreateResponseBody>::new()));
    let model_backend = Arc::new(StaticBackend {
        captured: captured_requests.clone(),
    });

    let unrestricted_policy = PermissionPolicyLayer {
        file_read: Some(RuleSet {
            deny: None,
            allow: Some(vec![".".to_string()]),
            default: Some(DefaultPermissionDecision::Allow),
        }),
        file_write: Some(RuleSet {
            deny: None,
            allow: Some(vec![".".to_string()]),
            default: Some(DefaultPermissionDecision::Allow),
        }),
        command_work_dir: Some(RuleSet {
            deny: None,
            allow: Some(vec![".".to_string()]),
            default: Some(DefaultPermissionDecision::Allow),
        }),
        http_hosts: Some(RuleSet {
            deny: None,
            allow: None,
            default: Some(DefaultPermissionDecision::Allow),
        }),
        deny_on_ask: None,
    };

    let cfg = ConfigRevision::new_merged(
        "Base prompt.".to_string(),
        ModelRequestSpec::new("gpt-4.1"),
        vec![
            ExtensionSpec {
                name: "permissions".to_string(),
                path: perms_wasm.to_string_lossy().to_string(),
                enabled: true,
                config: serde_json::json!({}),
                allowed_dirs: vec![],
                filter_env: vec![],
                ..Default::default()
            },
            ExtensionSpec {
                name: "file_editor".to_string(),
                path: file_editor_wasm.to_string_lossy().to_string(),
                enabled: true,
                config: serde_json::json!({}),
                allowed_dirs: vec![],
                filter_env: vec![],
                ..Default::default()
            },
        ],
    );

    let run_spec = CoreRunSpec {
        session_id: SessionId::new("sess_perm_open"),
        activation_id: ActivationId::new("act_perm_open"),
        workspace_root: ws_root,
        session_tmp_dir: tmp.path().join("tmp"),
        extra_tmp_dirs: vec![],
        ancestor_tmp_dirs: vec![],
        effective_config: cfg,
        effective_permissions: unrestricted_policy,
        tool_policy: QueueToolPolicy::default(),
        model_endpoint: ModelEndpointConfig {
            base_url: "http://127.0.0.1:9999/v1".to_string(),
            api_key: "sk-test".to_string(),
            ..Default::default()
        },
        max_turns: Some(3),
        max_tool_calls_per_turn: Some(DEFAULT_MAX_TOOL_CALLS_PER_TURN),
    };

    let summary = SubprocessExecutor::default()
        .execute(
            run_spec,
            host.clone(),
            model_backend,
            CancellationToken::new(),
        )
        .await
        .expect("subprocess executor should succeed");
    assert_eq!(summary.final_text, "All open.");

    let reqs = captured_requests.lock().unwrap();
    let instr = reqs[0].instructions.as_deref().unwrap_or("");
    assert!(
        !instr.contains("<permission_guidance>") && !instr.contains("request_permission"),
        "expected no permission guidance when unrestricted: {instr}"
    );
    let sent_tools = reqs[0].tools.as_deref().unwrap_or(&[]);
    let sent_tool_names: Vec<&str> = sent_tools
        .iter()
        .filter_map(|t| match t {
            openresponses_rust::Tool::Function { name, .. } => Some(name.as_str()),
            _ => None,
        })
        .collect();
    assert!(
        !sent_tool_names.contains(&"request_permission"),
        "expected no request_permission tool in model request: {sent_tool_names:?}"
    );
    assert!(sent_tool_names.contains(&"read"));

    let reported = host.reported_tools.lock().unwrap();
    assert!(!reported[0].iter().any(|t| t == "request_permission"));
    assert!(!host.reported_prompts.lock().unwrap()[0].contains_key("permissions"));
}
