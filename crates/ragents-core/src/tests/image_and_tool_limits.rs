use super::*;

fn write_test_rgb_png(path: &std::path::Path, w: u32, h: u32) {
    fn crc32(data: &[u8]) -> u32 {
        let mut crc = 0xFFFF_FFFFu32;
        for &b in data {
            crc ^= b as u32;
            for _ in 0..8 {
                let mask = (crc & 1).wrapping_neg();
                crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
            }
        }
        !crc
    }
    fn adler32(data: &[u8]) -> u32 {
        let mut a = 1u32;
        let mut b = 0u32;
        for &byte in data {
            a = (a + byte as u32) % 65521;
            b = (b + a) % 65521;
        }
        (b << 16) | a
    }
    fn push_chunk(out: &mut Vec<u8>, tag: &[u8; 4], data: &[u8]) {
        out.extend_from_slice(&(data.len() as u32).to_be_bytes());
        out.extend_from_slice(tag);
        out.extend_from_slice(data);
        let mut crc_in = Vec::with_capacity(4 + data.len());
        crc_in.extend_from_slice(tag);
        crc_in.extend_from_slice(data);
        out.extend_from_slice(&crc32(&crc_in).to_be_bytes());
    }

    let mut raw = Vec::with_capacity((h as usize) * (1 + (w as usize) * 3));
    for y in 0..h {
        raw.push(0);
        for x in 0..w {
            raw.push(((x * 13 + y * 5) % 255) as u8);
            raw.push(((x * 7 + y * 29) % 255) as u8);
            raw.push(((x + y) * 19 % 255) as u8);
        }
    }
    assert!(raw.len() <= u16::MAX as usize);
    let len = raw.len() as u16;
    let mut zlib = Vec::with_capacity(raw.len() + 11);
    zlib.extend_from_slice(&[0x78, 0x01, 0x01]);
    zlib.extend_from_slice(&len.to_le_bytes());
    zlib.extend_from_slice(&(!len).to_le_bytes());
    zlib.extend_from_slice(&raw);
    zlib.extend_from_slice(&adler32(&raw).to_be_bytes());

    let mut png = Vec::new();
    png.extend_from_slice(b"\x89PNG\r\n\x1a\n");
    let mut ihdr = Vec::with_capacity(13);
    ihdr.extend_from_slice(&w.to_be_bytes());
    ihdr.extend_from_slice(&h.to_be_bytes());
    ihdr.extend_from_slice(&[8, 2, 0, 0, 0]);
    push_chunk(&mut png, b"IHDR", &ihdr);
    push_chunk(&mut png, b"IDAT", &zlib);
    push_chunk(&mut png, b"IEND", &[]);
    std::fs::write(path, png).unwrap();
}

#[tokio::test]
async fn test_wasm_image_viewer_compression_and_per_turn_cap() {
    let wasm_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(
        "../../extensions/image_viewer/target/wasm32-wasip2/release/ragent_image_viewer_extension.wasm",
    );
    if !wasm_path.exists() {
        return;
    }

    let tmp = tempfile::tempdir().unwrap();
    let ws = tmp.path().join("ws");
    std::fs::create_dir_all(&ws).unwrap();
    write_test_rgb_png(&ws.join("photo.png"), 32, 32);

    let host = Arc::new(MockCoreHost {
        items: Mutex::new(vec![Item::user_message("inspect photo.png")]),
        events: Mutex::new(vec![]),
        ..Default::default()
    });

    // Turn 1: 3 calls with include_base64=true (limit=2 -> 3rd fails) + 1 call with include_base64=false (succeeds)
    let resp1 = make_openresponses_resource(
        "resp_img_1",
        "gpt-4.1",
        vec![
            Item::FunctionCall {
                id: Some("fc1".into()),
                call_id: "c1".into(),
                name: "view_image".into(),
                arguments: serde_json::json!({ "path": "photo.png", "detail": "thumbnail" })
                    .to_string(),
                status: None,
            },
            Item::FunctionCall {
                id: Some("fc2".into()),
                call_id: "c2".into(),
                name: "view_image".into(),
                arguments: serde_json::json!({ "path": "photo.png" }).to_string(),
                status: None,
            },
            Item::FunctionCall {
                id: Some("fc3".into()),
                call_id: "c3".into(),
                name: "view_image".into(),
                arguments: serde_json::json!({ "path": "photo.png" }).to_string(),
                status: None,
            },
            Item::FunctionCall {
                id: Some("fc4".into()),
                call_id: "c4".into(),
                name: "view_image".into(),
                arguments: serde_json::json!({ "path": "photo.png", "include_base64": false })
                    .to_string(),
                status: None,
            },
        ],
        None,
    );
    // Turn 2: counter resets -> next include_base64=true succeeds!
    let resp2 = make_openresponses_resource(
        "resp_img_2",
        "gpt-4.1",
        vec![Item::FunctionCall {
            id: Some("fc5".into()),
            call_id: "c5".into(),
            name: "view_image".into(),
            arguments: serde_json::json!({ "path": "photo.png" }).to_string(),
            status: None,
        }],
        None,
    );
    let resp3 = make_openresponses_resource(
        "resp_img_3",
        "gpt-4.1",
        vec![Item::assistant_message("Images checked.")],
        None,
    );

    let model_backend = Arc::new(MockModelBackend {
        responses: Mutex::new(vec![resp1, resp2, resp3]),
    });

    let cfg = ConfigRevision::new_merged(
        "You can inspect images.".into(),
        ModelRequestSpec::new("gpt-4.1"),
        vec![ExtensionSpec {
            name: "image_viewer".into(),
            path: wasm_path.to_string_lossy().into(),
            enabled: true,
            config: serde_json::json!({ "max_images_per_turn": 2 }),
            allowed_dirs: vec![],
            filter_env: vec![],
            ..Default::default()
        }],
    );

    let run_spec = CoreRunSpec {
        session_id: SessionId::new("sess_img_wasm"),
        activation_id: ActivationId::new("act_img_wasm"),
        workspace_root: ws,
        session_tmp_dir: tmp.path().join("tmp"),
        extra_tmp_dirs: vec![],
        ancestor_tmp_dirs: vec![],
        effective_config: cfg,
        effective_permissions: PermissionPolicyLayer::default(),
        tool_policy: QueueToolPolicy::default(),
        model_endpoint: ModelEndpointConfig {
            base_url: "http://127.0.0.1:9999/v1".into(),
            api_key: "sk-local".into(),
            ..Default::default()
        },
        max_turns: Some(6),
        max_tool_calls_per_turn: Some(DEFAULT_MAX_TOOL_CALLS_PER_TURN),
    };

    let summary = InProcessExecutor
        .execute(
            run_spec,
            host.clone(),
            model_backend,
            CancellationToken::new(),
        )
        .await
        .expect("execute image_viewer wasm");
    assert_eq!(summary.final_text, "Images checked.");

    let items = host.items.lock().unwrap();
    let find_out = |cid: &str| -> String {
        items
            .iter()
            .find_map(|it| match it {
                Item::FunctionCallOutput {
                    call_id, output, ..
                } if call_id == cid => Some(serde_json::to_string(output).unwrap()),
                _ => None,
            })
            .unwrap()
    };

    assert!(
        find_out("c1").contains("data:image/webp;base64,"),
        "c1: {}",
        find_out("c1")
    );
    assert!(
        find_out("c2").contains("data:image/webp;base64,"),
        "c2: {}",
        find_out("c2")
    );
    assert!(
        find_out("c3").contains("too many view_image calls in a single turn (3 > max 2"),
        "c3: {}",
        find_out("c3")
    );
    assert!(
        find_out("c4").contains("metadata only"),
        "c4: {}",
        find_out("c4")
    );
    assert!(
        find_out("c5").contains("data:image/webp;base64,"),
        "c5: {}",
        find_out("c5")
    );
}

struct RecordingMockModelBackend {
    responses: Mutex<Vec<ResponseResource>>,
    seen_requests: Mutex<Vec<CreateResponseBody>>,
}

#[async_trait]
impl ModelBackend for RecordingMockModelBackend {
    async fn create_response(
        &self,
        _endpoint: &ModelEndpointConfig,
        request: CreateResponseBody,
    ) -> Result<ResponseResource, CoreError> {
        self.seen_requests.lock().unwrap().push(request);
        let mut guard = self.responses.lock().unwrap();
        if guard.is_empty() {
            return Err(CoreError::ResponseFailed("no more mock responses".into()));
        }
        Ok(guard.remove(0))
    }
}

fn make_n_function_calls_response(resp_id: &str, count: usize, prefix: &str) -> ResponseResource {
    let items = (0..count)
        .map(|i| Item::FunctionCall {
            id: None,
            call_id: format!("{prefix}_call_{i}"),
            name: "unknown_noop_tool".to_string(),
            arguments: "{}".to_string(),
            status: None,
        })
        .collect();
    make_openresponses_resource(resp_id, "gpt-4.1", items, None)
}

#[tokio::test]
async fn test_max_tool_calls_per_turn_retries_and_injects_reminder_after_three_failures() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let host = Arc::new(MockCoreHost {
        items: Mutex::new(vec![Item::user_message("please proceed carefully")]),
        events: Mutex::new(vec![]),
        ..Default::default()
    });

    // Limit = 2.
    // Attempt 1..=3 return 4 calls (>2), attempt 4 (with injected reminder) returns 1 call (<=2),
    // tool runs (returns unknown tool error output), and turn 2 finishes with assistant text.
    let model_backend = Arc::new(RecordingMockModelBackend {
        responses: Mutex::new(vec![
            make_n_function_calls_response("resp_excess_1", 4, "a1"),
            make_n_function_calls_response("resp_excess_2", 3, "a2"),
            make_n_function_calls_response("resp_excess_3", 5, "a3"),
            make_n_function_calls_response("resp_ok_4", 1, "a4"),
            make_openresponses_resource(
                "resp_final",
                "gpt-4.1",
                vec![Item::assistant_message("Done within limit.")],
                None,
            ),
        ]),
        seen_requests: Mutex::new(Vec::new()),
    });

    let cfg = ConfigRevision::new_merged(
        "Base prompt.".to_string(),
        ModelRequestSpec::new("gpt-4.1"),
        vec![],
    );
    let run_spec = CoreRunSpec {
        session_id: SessionId::new("sess_tool_cap_ok"),
        activation_id: ActivationId::new("act_tool_cap_ok"),
        workspace_root: tmp.path().join("ws"),
        session_tmp_dir: tmp.path().join("tmp"),
        extra_tmp_dirs: vec![],
        ancestor_tmp_dirs: vec![],
        effective_config: cfg,
        effective_permissions: PermissionPolicyLayer::default(),
        tool_policy: QueueToolPolicy::default(),
        model_endpoint: ModelEndpointConfig::default(),
        max_turns: Some(4),
        max_tool_calls_per_turn: Some(2),
    };

    let summary = InProcessExecutor
        .execute(
            run_spec,
            host.clone(),
            model_backend.clone(),
            CancellationToken::new(),
        )
        .await
        .expect("should recover on 4th attempt after reminder");
    assert_eq!(summary.final_text, "Done within limit.");

    let reqs = model_backend.seen_requests.lock().unwrap();
    assert_eq!(
        reqs.len(),
        5,
        "3 plain attempts + 1 reminded attempt + 1 final turn"
    );

    let has_reminder = |req: &CreateResponseBody| -> bool {
        let Some(openresponses_rust::Input::Items(ref items)) = req.input else {
            return false;
        };
        items.iter().any(|it| match it {
            Item::Message { content, .. } => content.iter().any(|part| match part {
                openresponses_rust::MessageContent::InputText { text }
                | openresponses_rust::MessageContent::PlainText { text } => {
                    text.contains("单次不允许超过 2 次工具使用")
                }
                _ => false,
            }),
            _ => false,
        })
    };

    assert!(
        !has_reminder(&reqs[0]),
        "attempt 1 must not inject reminder"
    );
    assert!(
        !has_reminder(&reqs[1]),
        "attempt 2 must not inject reminder"
    );
    assert!(
        !has_reminder(&reqs[2]),
        "attempt 3 must not inject reminder"
    );
    assert!(
        has_reminder(&reqs[3]),
        "attempt 4 (after 3 consecutive failures) must inject reminder"
    );
    assert!(
        !has_reminder(&reqs[4]),
        "transient reminder must NOT leak into subsequent turns"
    );

    // Ensure rejected oversized responses were never committed to host items
    let items = host.items.lock().unwrap();
    let fc_ids: Vec<String> = items
        .iter()
        .filter_map(|it| match it {
            Item::FunctionCall { call_id, .. } => Some(call_id.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(fc_ids, vec!["a4_call_0".to_string()]);
}

#[tokio::test]
async fn test_max_tool_calls_per_turn_fails_when_fourth_reminded_attempt_still_exceeds() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let host = Arc::new(MockCoreHost {
        items: Mutex::new(vec![Item::user_message(
            "please stop calling too many tools",
        )]),
        events: Mutex::new(vec![]),
        ..Default::default()
    });

    let model_backend = Arc::new(RecordingMockModelBackend {
        responses: Mutex::new(vec![
            make_n_function_calls_response("r1", 5, "b1"),
            make_n_function_calls_response("r2", 4, "b2"),
            make_n_function_calls_response("r3", 3, "b3"),
            make_n_function_calls_response("r4", 3, "b4"),
        ]),
        seen_requests: Mutex::new(Vec::new()),
    });

    let cfg = ConfigRevision::new_merged(
        "Base prompt.".to_string(),
        ModelRequestSpec::new("gpt-4.1"),
        vec![],
    );
    let run_spec = CoreRunSpec {
        session_id: SessionId::new("sess_tool_cap_fail"),
        activation_id: ActivationId::new("act_tool_cap_fail"),
        workspace_root: tmp.path().join("ws"),
        session_tmp_dir: tmp.path().join("tmp"),
        extra_tmp_dirs: vec![],
        ancestor_tmp_dirs: vec![],
        effective_config: cfg,
        effective_permissions: PermissionPolicyLayer::default(),
        tool_policy: QueueToolPolicy::default(),
        model_endpoint: ModelEndpointConfig::default(),
        max_turns: Some(4),
        max_tool_calls_per_turn: Some(2),
    };

    let err = InProcessExecutor
        .execute(
            run_spec,
            host.clone(),
            model_backend.clone(),
            CancellationToken::new(),
        )
        .await
        .expect_err("must error out for human handling after 4th failed attempt");
    let msg = err.to_string();
    assert!(
        msg.contains("单次工具调用数量超过限制") && msg.contains("上限 2 个"),
        "unexpected error: {msg}"
    );
    assert_eq!(model_backend.seen_requests.lock().unwrap().len(), 4);

    // Nothing from rejected attempts should be committed to session SSOT
    let items = host.items.lock().unwrap();
    assert_eq!(items.len(), 1, "only initial user message should remain");
}

#[tokio::test]
async fn test_max_tool_calls_per_turn_none_allows_arbitrary_calls() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let host = Arc::new(MockCoreHost {
        items: Mutex::new(vec![Item::user_message("run 12 calls")]),
        events: Mutex::new(vec![]),
        ..Default::default()
    });

    let model_backend = Arc::new(RecordingMockModelBackend {
        responses: Mutex::new(vec![
            make_n_function_calls_response("r_12", 12, "u"),
            make_openresponses_resource(
                "r_done",
                "gpt-4.1",
                vec![Item::assistant_message("All 12 dispatched.")],
                None,
            ),
        ]),
        seen_requests: Mutex::new(Vec::new()),
    });

    let cfg = ConfigRevision::new_merged(
        "Base prompt.".to_string(),
        ModelRequestSpec::new("gpt-4.1"),
        vec![],
    );
    let run_spec = CoreRunSpec {
        session_id: SessionId::new("sess_tool_cap_none"),
        activation_id: ActivationId::new("act_tool_cap_none"),
        workspace_root: tmp.path().join("ws"),
        session_tmp_dir: tmp.path().join("tmp"),
        extra_tmp_dirs: vec![],
        ancestor_tmp_dirs: vec![],
        effective_config: cfg,
        effective_permissions: PermissionPolicyLayer::default(),
        tool_policy: QueueToolPolicy::default(),
        model_endpoint: ModelEndpointConfig::default(),
        max_turns: Some(4),
        max_tool_calls_per_turn: None,
    };

    let summary = InProcessExecutor
        .execute(
            run_spec,
            host.clone(),
            model_backend.clone(),
            CancellationToken::new(),
        )
        .await
        .expect("unlimited should allow 12 tool calls");
    assert_eq!(summary.final_text, "All 12 dispatched.");
    assert_eq!(model_backend.seen_requests.lock().unwrap().len(), 2);
}
