use super::*;

#[tokio::test]
async fn test_dynamic_tool_policy_reenable_mid_activation_on_realtime_drain() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let ws = tmp.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    std::fs::write(ws.join("note.txt"), "initial-content\n").unwrap();

    let wasm_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm");
    if !wasm_path.exists() {
        eprintln!(
            "skipping: file_editor wasm not built at {}",
            wasm_path.display()
        );
        return;
    }

    struct DynamicToolHost {
        items: Mutex<Vec<Item>>,
        pending_realtime: Mutex<Vec<DrainedRealtimeBatch>>,
        reported_tools: Mutex<Vec<Vec<String>>>,
        turn_counter: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl CoreHost for DynamicToolHost {
        async fn load_effective_context(&self) -> Result<Vec<Item>, CoreError> {
            Ok(self.items.lock().unwrap().clone())
        }
        async fn report_prepared_config(
            &self,
            _extension_prompts: std::collections::BTreeMap<String, String>,
            effective_tools: Vec<String>,
        ) -> Result<(), CoreError> {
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
            capability: CapabilityRequest,
            _reason: Option<String>,
        ) -> Result<PermissionOutcome, CoreError> {
            Ok(PermissionOutcome::allowed_with(capability, true))
        }
        async fn drain_realtime_messages(
            &self,
            turn_id: Option<TurnId>,
        ) -> Result<DrainedRealtimeBatch, CoreError> {
            let mut guard = self.pending_realtime.lock().unwrap();
            if turn_id.is_some() {
                let idx = self
                    .turn_counter
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if idx == 1 && !guard.is_empty() {
                    return Ok(guard.remove(0));
                }
                return Ok(DrainedRealtimeBatch::default());
            } else if !guard.is_empty() {
                return Ok(guard.remove(0));
            }
            Ok(DrainedRealtimeBatch::default())
        }
    }

    struct DynamicToolModel {
        seen_tool_lists: Mutex<Vec<Vec<String>>>,
        step: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl ModelBackend for DynamicToolModel {
        async fn create_response(
            &self,
            _endpoint: &ModelEndpointConfig,
            request: CreateResponseBody,
        ) -> Result<ResponseResource, CoreError> {
            let tool_names: Vec<String> = serde_json::to_value(&request.tools)
                .ok()
                .and_then(|v| v.as_array().cloned())
                .map(|arr| {
                    arr.into_iter()
                        .filter_map(|t| t.get("name").and_then(|n| n.as_str()).map(String::from))
                        .collect()
                })
                .unwrap_or_default();
            self.seen_tool_lists.lock().unwrap().push(tool_names);

            let s = self.step.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            match s {
                0 => Ok(make_openresponses_resource(
                    "r1",
                    "gpt-4.1",
                    vec![Item::FunctionCall {
                        id: Some("fc1".into()),
                        call_id: "c1".into(),
                        name: "read".into(),
                        arguments: r#"{"path":"note.txt"}"#.into(),
                        status: Some(openresponses_rust::FunctionCallStatus::Completed),
                    }],
                    None,
                )),
                1 => Ok(make_openresponses_resource(
                    "r2",
                    "gpt-4.1",
                    vec![Item::FunctionCall {
                        id: Some("fc2".into()),
                        call_id: "c2".into(),
                        name: "write".into(),
                        arguments: r#"{"path":"out.txt","content":"unlocked!"}"#.into(),
                        status: Some(openresponses_rust::FunctionCallStatus::Completed),
                    }],
                    None,
                )),
                2 => Ok(make_openresponses_resource(
                    "r3",
                    "gpt-4.1",
                    vec![Item::assistant_message("after write")],
                    None,
                )),
                _ => Ok(make_openresponses_resource(
                    "r4",
                    "gpt-4.1",
                    vec![Item::assistant_message("final silent")],
                    None,
                )),
            }
        }
    }

    let host = Arc::new(DynamicToolHost {
        items: Mutex::new(vec![Item::user_message("Start muted observation")]),
        pending_realtime: Mutex::new(vec![
            // Drained at begin_turn of Turn 2: re-enables write_file!
            DrainedRealtimeBatch {
                items: vec![Item::user_message("Realtime: enable write now!")],
                tool_policies: vec![QueueToolPolicy::with_enabled(["write".to_string()])],
            },
            // Drained at commit_model_output_with_drain of Turn 3: disables write again!
            DrainedRealtimeBatch {
                items: vec![Item::user_message("Realtime: disable write again")],
                tool_policies: vec![QueueToolPolicy::with_disabled(["write".to_string()])],
            },
        ]),
        reported_tools: Mutex::new(vec![]),
        turn_counter: std::sync::atomic::AtomicUsize::new(0),
    });

    let cfg = ConfigRevision::new_merged(
        "sys".to_string(),
        ModelRequestSpec::new("gpt-4.1"),
        vec![ExtensionSpec {
            name: "file_editor".to_string(),
            path: wasm_path.to_string_lossy().to_string(),
            enabled: true,
            config: serde_json::json!({}),
            allowed_dirs: vec![],
            filter_env: vec![],
            ..Default::default()
        }],
    );

    let run_spec = CoreRunSpec {
        session_id: SessionId::new("sess_dyn"),
        activation_id: ActivationId::new("act_dyn"),
        workspace_root: ws.clone(),
        session_tmp_dir: tmp.path().join("tmp"),
        extra_tmp_dirs: vec![],
        ancestor_tmp_dirs: vec![],
        effective_config: cfg,
        effective_permissions: PermissionPolicyLayer::default(),
        tool_policy: QueueToolPolicy::with_disabled(["write".to_string()]),
        model_endpoint: ModelEndpointConfig {
            base_url: "http://127.0.0.1:9999/v1".into(),
            api_key: "sk-test".into(),
            ..Default::default()
        },
        max_turns: Some(6),
        max_tool_calls_per_turn: Some(DEFAULT_MAX_TOOL_CALLS_PER_TURN),
    };

    let model = Arc::new(DynamicToolModel {
        seen_tool_lists: Mutex::new(vec![]),
        step: std::sync::atomic::AtomicUsize::new(0),
    });

    let summary = InProcessExecutor
        .execute(
            run_spec,
            host.clone(),
            model.clone(),
            CancellationToken::new(),
        )
        .await
        .expect("dynamic tool policy activation should succeed");
    assert_eq!(summary.final_text, "final silent");
    assert_eq!(
        std::fs::read_to_string(ws.join("out.txt")).unwrap(),
        "unlocked!"
    );

    let seen = model.seen_tool_lists.lock().unwrap().clone();
    assert_eq!(seen.len(), 4);
    assert!(
        !seen[0].contains(&"write".to_string()),
        "Turn 1 must disable write"
    );
    assert!(
        seen[1].contains(&"write".to_string()),
        "Turn 2 must re-enable write mid-activation"
    );
    assert!(
        seen[2].contains(&"write".to_string()),
        "Turn 3 keeps write enabled"
    );
    assert!(
        !seen[3].contains(&"write".to_string()),
        "Turn 4 disables write after commit drain"
    );

    let reported = host.reported_tools.lock().unwrap().clone();
    assert_eq!(reported.len(), 3);
    assert!(!reported[0].contains(&"write".to_string()));
    assert!(reported[1].contains(&"write".to_string()));
    assert!(!reported[2].contains(&"write".to_string()));
}

#[test]
fn test_sandbox_ancestor_tmp_dirs_allow_existing_only_without_widening() {
    let tmp = tempfile::tempdir().unwrap();
    let ws = tmp.path().join("ws");
    let sessions_parent = tmp.path().join("daemon-tmp/sessions");
    let curr_tmp = sessions_parent.join("sess_curr");
    let existing_anc = sessions_parent.join("sess_prev");
    let missing_anc = sessions_parent.join("sess_missing_other_node");
    let unrelated_sess = sessions_parent.join("sess_unrelated");

    std::fs::create_dir_all(&ws).unwrap();
    std::fs::create_dir_all(existing_anc.join("tmp")).unwrap();
    std::fs::create_dir_all(unrelated_sess.join("tmp")).unwrap();

    let sandbox = SandboxState::from_policy_with_tmp_dirs(
        SandboxMode::Auto,
        &ws,
        &curr_tmp,
        &[],
        &[existing_anc.clone(), missing_anc.clone()],
        &PermissionPolicyLayer::default(),
    );

    // Existing ancestor tmp dir is readable & writable, without creating missing_anc on disk
    assert!(sandbox.is_path_readable(&existing_anc.join("tmp/image.png")));
    assert!(sandbox.is_path_writable(&existing_anc.join("tmp/image.png")));
    assert!(!missing_anc.exists());
    assert!(!sandbox.is_path_readable(&unrelated_sess.join("tmp/secret.png")));

    // WASI preopen list must include existing_anc, and MUST NOT widen missing_anc to `sessions_parent`!
    let (w_dirs, r_dirs) = sandbox.wasi_preopen_dirs();
    let norm_sessions_parent = crate::sandbox::canonicalize_or_normalize(&sessions_parent);
    let norm_existing = crate::sandbox::canonicalize_or_normalize(&existing_anc);
    assert!(w_dirs.contains(&existing_anc) || w_dirs.contains(&norm_existing));
    assert!(!w_dirs.contains(&sessions_parent) && !w_dirs.contains(&norm_sessions_parent));
    assert!(!r_dirs.contains(&sessions_parent) && !r_dirs.contains(&norm_sessions_parent));
}

#[test]
fn test_context_project_prepare_continue_rewrites_projected_items() {
    use crate::hooks::protocol::{FlowControl, TransformResult};
    use crate::runner::{
        resolve_context_projection_outcome, validate_context_projection_payload,
        ContextProjectionOutcome,
    };

    let original = vec![
        Item::user_message("first message"),
        Item::user_message("second message"),
    ];
    let rewritten = vec![Item::user_message("projected summary only")];
    let payload = serde_json::to_value(&rewritten).unwrap();
    validate_context_projection_payload(&payload).unwrap();
    assert!(validate_context_projection_payload(&serde_json::json!({"bad": true})).is_err());

    let out = resolve_context_projection_outcome(
        original.clone(),
        TransformResult {
            payload,
            control: FlowControl::Continue,
        },
    )
    .unwrap();
    match out {
        ContextProjectionOutcome::Projected(items) => {
            assert_eq!(items.len(), 1);
            assert_eq!(items, rewritten);
        }
        ContextProjectionOutcome::CompactionRequested(_) => {
            panic!("expected Projected, got CompactionRequested");
        }
    }

    // Skip preserves original items
    let skipped = resolve_context_projection_outcome(
        original.clone(),
        TransformResult {
            payload: serde_json::json!({"ignored": true}),
            control: FlowControl::Skip,
        },
    )
    .unwrap();
    match skipped {
        ContextProjectionOutcome::Projected(items) => assert_eq!(items, original),
        ContextProjectionOutcome::CompactionRequested(_) => panic!("unexpected stop"),
    }
}

#[tokio::test]
async fn test_in_process_executor_reports_turn_duration_ms() {
    struct TimedHost {
        items: Mutex<Vec<Item>>,
        recorded_durations: Mutex<Vec<Option<u64>>>,
    }

    #[async_trait]
    impl CoreHost for TimedHost {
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
            Ok(BatchSeq::new(2))
        }
        async fn commit_model_output_with_drain(
            &self,
            turn_id: &TurnId,
            response_id: Option<String>,
            items: Vec<Item>,
            usage: Option<Usage>,
            _drain_realtime: bool,
        ) -> Result<CommitModelOutputResult, CoreError> {
            let batch_seq = self
                .commit_model_output(turn_id, response_id, items, usage)
                .await?;
            Ok(CommitModelOutputResult {
                batch_seq,
                drained_realtime: DrainedRealtimeBatch::default(),
            })
        }
        async fn commit_model_output_with_drain_timed(
            &self,
            turn_id: &TurnId,
            response_id: Option<String>,
            items: Vec<Item>,
            usage: Option<Usage>,
            drain_realtime: bool,
            duration_ms: Option<u64>,
        ) -> Result<CommitModelOutputResult, CoreError> {
            self.recorded_durations.lock().unwrap().push(duration_ms);
            self.commit_model_output_with_drain(turn_id, response_id, items, usage, drain_realtime)
                .await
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
            Ok(BatchSeq::new(3))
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
            capability: CapabilityRequest,
            _reason: Option<String>,
        ) -> Result<PermissionOutcome, CoreError> {
            Ok(PermissionOutcome::Allowed {
                effective_capability: Some(capability),
                persist_in_activation: false,
            })
        }
    }

    struct SlowMockBackend;
    #[async_trait]
    impl ModelBackend for SlowMockBackend {
        async fn create_response(
            &self,
            _endpoint: &ModelEndpointConfig,
            _request: CreateResponseBody,
        ) -> Result<ResponseResource, CoreError> {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            Ok(make_openresponses_resource(
                "resp_timed",
                "gpt-4.1",
                vec![Item::assistant_message("done")],
                None,
            ))
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let host = Arc::new(TimedHost {
        items: Mutex::new(vec![Item::user_message("hi")]),
        recorded_durations: Mutex::new(Vec::new()),
    });
    let run_spec = CoreRunSpec {
        session_id: SessionId::new("sess_timed"),
        activation_id: ActivationId::new("act_timed"),
        workspace_root: tmp.path().join("ws"),
        session_tmp_dir: tmp.path().join("tmp"),
        extra_tmp_dirs: vec![],
        ancestor_tmp_dirs: vec![],
        effective_config: ConfigRevision::new_merged(
            "sys".to_string(),
            ModelRequestSpec::new("gpt-4.1"),
            vec![],
        ),
        effective_permissions: PermissionPolicyLayer::default(),
        tool_policy: QueueToolPolicy::default(),
        model_endpoint: ModelEndpointConfig::default(),
        max_turns: Some(2),
        max_tool_calls_per_turn: Some(DEFAULT_MAX_TOOL_CALLS_PER_TURN),
    };
    InProcessExecutor
        .execute(
            run_spec,
            host.clone(),
            Arc::new(SlowMockBackend),
            CancellationToken::new(),
        )
        .await
        .unwrap();

    let durs = host.recorded_durations.lock().unwrap();
    assert_eq!(durs.len(), 1);
    assert!(durs[0].unwrap() >= 10, "expected >=10ms, got {:?}", durs[0]);
}

#[test]
fn test_linux_bwrap_command_restrict_reads_mount_order_and_denied_file_mask() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let ws = root.join("ws");
    let sess_tmp = root.join("sess_tmp");
    let ext_read = root.join("allowed_read");
    let denied_dir = ws.join("secrets_dir");
    let denied_file = ws.join(".env");
    let denied_write = ws.join("locked");
    std::fs::create_dir_all(&ws).unwrap();
    std::fs::create_dir_all(&sess_tmp).unwrap();
    std::fs::create_dir_all(&ext_read).unwrap();
    std::fs::create_dir_all(&denied_dir).unwrap();
    std::fs::create_dir_all(&denied_write).unwrap();
    std::fs::write(&denied_file, "SECRET=123").unwrap();

    let cmd = crate::sandbox::build_linux_bwrap_command(
        &ws,
        "true",
        &[ws.clone(), sess_tmp.clone()],
        std::slice::from_ref(&denied_write),
        &[denied_dir.clone(), denied_file.clone()],
        &[ws.clone(), sess_tmp.clone(), ext_read.clone()],
        true,
    );

    let args: Vec<String> = cmd
        .as_std()
        .get_args()
        .map(|a| a.to_string_lossy().into_owned())
        .collect();

    let canon_ext_read = std::fs::canonicalize(&ext_read)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let canon_ws = std::fs::canonicalize(&ws)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let canon_denied_write = std::fs::canonicalize(&denied_write)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let canon_denied_dir = std::fs::canonicalize(&denied_dir)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let canon_denied_file = std::fs::canonicalize(&denied_file)
        .unwrap()
        .to_string_lossy()
        .into_owned();

    let pos = |needle: &[&str]| -> usize {
        args.windows(needle.len())
            .position(|w| w.iter().zip(needle.iter()).all(|(a, b)| a == b))
            .unwrap_or_else(|| panic!("missing arg sequence {needle:?} in {args:?}"))
    };

    let tmpfs_temp_idx = args
        .windows(2)
        .position(|w| w[0] == "--tmpfs" && w[1] != canon_denied_dir)
        .expect("expected --tmpfs masking base temp/home directory under restrict_reads");
    let ro_ext_idx = pos(&["--ro-bind", &canon_ext_read, &canon_ext_read]);
    let bind_ws_idx = pos(&["--bind", &canon_ws, &canon_ws]);
    let ro_dw_idx = pos(&["--ro-bind", &canon_denied_write, &canon_denied_write]);
    let tmpfs_dd_idx = pos(&["--tmpfs", &canon_denied_dir]);
    let null_df_idx = pos(&["--ro-bind", "/dev/null", &canon_denied_file]);

    assert!(tmpfs_temp_idx < ro_ext_idx, "args: {args:?}");
    assert!(ro_ext_idx < bind_ws_idx, "args: {args:?}");
    assert!(bind_ws_idx < ro_dw_idx, "args: {args:?}");
    assert!(ro_dw_idx < tmpfs_dd_idx, "args: {args:?}");
    assert!(ro_dw_idx < null_df_idx, "args: {args:?}");
}
