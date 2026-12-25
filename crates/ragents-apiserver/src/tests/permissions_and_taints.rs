use super::*;

#[test]
fn test_automatic_permission_pruning_across_scopes() {
    let store = SqliteStore::open_in_memory().unwrap();
    let node_id = NodeId::new("amd-fedora-01");
    register_test_node(&store, node_id.as_str(), vec!["gpt-4.1"], 30_000);

    // Session 1 in `/tmp/u/src/anima` with a narrower AllowSession grant
    let mut anima_sess_perms = PermissionPolicyLayer::default();
    anima_sess_perms.grant_capability(&CapabilityRequest::FileRead {
        path: PathBuf::from("/tmp/u/src/minimax/ComfyUI"),
    });
    anima_sess_perms.grant_capability(&CapabilityRequest::FileRead {
        path: PathBuf::from("/tmp/u/src/unrelated"),
    });

    let (anima_resp, dispatches) = store
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_anima")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: node_id.clone(),
                    workspace_path: PathBuf::from("/tmp/u/src/anima"),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: None,
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: anima_sess_perms,
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text("run")),
        })
        .unwrap();
    let act_id = anima_resp.spawned_activation_id.unwrap().to_string();
    let lease_epoch = dispatches[0].lease_epoch;

    // Session 2 in `/tmp/u/src/moss-image` (different workspace) with the same subpath grant
    let mut moss_sess_perms = PermissionPolicyLayer::default();
    moss_sess_perms.grant_capability(&CapabilityRequest::FileRead {
        path: PathBuf::from("/tmp/u/src/minimax/ComfyUI"),
    });
    store
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_moss")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: node_id.clone(),
                    workspace_path: PathBuf::from("/tmp/u/src/moss-image"),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: None,
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: moss_sess_perms,
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: None,
        })
        .unwrap();

    // Floating session bound to the node must retain its AllowSession rules across AllowNode
    let mut float_perms = PermissionPolicyLayer::default();
    float_perms.grant_capability(&CapabilityRequest::FileRead {
        path: PathBuf::from("/tmp/u/models/anima"),
    });
    store
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_float")),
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
                permissions: float_perms,
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: None,
        })
        .unwrap();

    // Request FileRead `/tmp/u/src/minimax` on `sess_anima` and approve as AllowWorkspace
    let req_ws = PermissionRequestId::generate();
    store
        .emit_daemon_event(
            &SessionId::new("sess_anima"),
            &ActivationId::new(&act_id),
            lease_epoch,
            None,
            SessionEvent::PermissionRequested {
                request: PermissionRequest {
                    id: req_ws.clone(),
                    session_id: SessionId::new("sess_anima"),
                    activation_id: ActivationId::new(&act_id),
                    extension_id: Some("shell".to_string()),
                    capability: CapabilityRequest::FileRead {
                        path: PathBuf::from("/tmp/u/src/minimax"),
                    },
                    original_path: None,
                    reason: None,
                    created_at: Utc::now(),
                },
            },
        )
        .unwrap();
    let mut res_map = BTreeMap::new();
    res_map.insert(
        req_ws,
        PermissionResolutionSpec {
            decision: PermissionDecision::AllowWorkspace,
            override_path: None,
            message: None,
            responded_at: Utc::now(),
        },
    );
    store
        .patch_activation(
            &ActivationId::new(&act_id),
            PatchActivationSpecRequest {
                desired_phase: None,
                interaction_responses: res_map,
            },
        )
        .unwrap();

    // `sess_anima` must have `/tmp/u/src/minimax/ComfyUI` pruned while keeping `/tmp/u/src/unrelated`
    let anima_after_ws = store
        .get_session(&SessionId::new("sess_anima"))
        .unwrap()
        .unwrap();
    assert_eq!(
        anima_after_ws
            .spec
            .permissions
            .file_read
            .as_ref()
            .and_then(|r| r.allow.as_deref()),
        Some(&["/tmp/u/src/unrelated".to_string()][..])
    );

    // `sess_moss` (different workspace) must NOT be pruned by anima's AllowWorkspace
    let moss_after_ws = store
        .get_session(&SessionId::new("sess_moss"))
        .unwrap()
        .unwrap();
    assert_eq!(
        moss_after_ws
            .spec
            .permissions
            .file_read
            .as_ref()
            .and_then(|r| r.allow.as_deref()),
        Some(&["/tmp/u/src/minimax/ComfyUI".to_string()][..])
    );

    // Now patch node `granted_permissions` (AllowNode) with FileRead `/tmp/u/src/minimax`
    // and FileRead `/tmp/u/models`: both anima workspace grant & moss session grant for minimax
    // must be pruned, while floating session keeps its rule.
    let mut node_granted = PermissionPolicyLayer::default();
    node_granted.grant_capability(&CapabilityRequest::FileRead {
        path: PathBuf::from("/tmp/u/src/minimax"),
    });
    node_granted.grant_capability(&CapabilityRequest::FileRead {
        path: PathBuf::from("/tmp/u/models"),
    });
    let node_after = store
        .patch_node(
            &node_id,
            PatchNodeSpecRequest {
                granted_permissions: Some(node_granted),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(
        !node_after
            .spec
            .workspace_permissions
            .contains_key("/tmp/u/src/anima")
            && !node_after
                .spec
                .workspace_permissions
                .contains_key("/private/tmp/u/src/anima"),
        "empty workspace_permissions map entry should be cleaned up"
    );
    let moss_after_node = store
        .get_session(&SessionId::new("sess_moss"))
        .unwrap()
        .unwrap();
    assert!(moss_after_node.spec.permissions.is_empty());

    let float_after_node = store
        .get_session(&SessionId::new("sess_float"))
        .unwrap()
        .unwrap();
    assert_eq!(
        float_after_node
            .spec
            .permissions
            .file_read
            .as_ref()
            .and_then(|r| r.allow.as_deref()),
        Some(&["/tmp/u/models/anima".to_string()][..])
    );
}

#[test]
fn test_write_grant_prunes_lower_read_respecting_write_deny() {
    let store = SqliteStore::open_in_memory().unwrap();
    let node_id = NodeId::new("node_write_prune");
    let mut base_perms = PermissionPolicyLayer::default();
    base_perms.file_write = Some(RuleSet {
        allow: Some(vec![".".to_string()]),
        deny: Some(vec!["/tmp/u/data/locked".to_string()]),
        default: Some(DefaultPermissionDecision::Ask),
    });
    store
        .register_node_with_seed(
            node_id.clone(),
            "node_write_prune.local".into(),
            "linux".into(),
            "x86_64".into(),
            BTreeMap::new(),
            vec!["gpt-4.1".into()],
            Some("gpt-4.1".into()),
            None,
            base_perms,
            vec![],
            vec!["/tmp".into()],
            4,
            30_000,
        )
        .unwrap();

    // Workspace already has FileRead on /tmp/u/data/normal and /tmp/u/data/locked/readme
    let mut ws_layer = PermissionPolicyLayer::default();
    ws_layer.grant_capability(&CapabilityRequest::FileRead {
        path: PathBuf::from("/tmp/u/data/normal"),
    });
    ws_layer.grant_capability(&CapabilityRequest::FileRead {
        path: PathBuf::from("/tmp/u/data/locked/readme"),
    });
    let mut ws_map = BTreeMap::new();
    ws_map.insert("/tmp/u/ws".to_string(), ws_layer);
    store
        .patch_node(
            &node_id,
            PatchNodeSpecRequest {
                workspace_permissions: Some(ws_map),
                ..Default::default()
            },
        )
        .unwrap();

    // Create pinned session with redundant FileRead under /tmp/u/data/other
    let mut sess_perms = PermissionPolicyLayer::default();
    sess_perms.grant_capability(&CapabilityRequest::FileRead {
        path: PathBuf::from("/tmp/u/data/other/file.txt"),
    });
    let (created, _) = store
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_write_prune")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: node_id.clone(),
                    workspace_path: PathBuf::from("/tmp/u/ws"),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: None,
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: sess_perms,
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: None,
        })
        .unwrap();
    assert_eq!(created.session.metadata.id, "sess_write_prune");

    // Grant AllowNode FileWrite on /tmp/u/data -> must prune /tmp/u/data/normal (ws) and /tmp/u/data/other/file.txt (sess),
    // while preserving /tmp/u/data/locked/readme because base_permissions has file_write.deny on /tmp/u/data/locked!
    let mut node_grant = PermissionPolicyLayer::default();
    node_grant.grant_capability(&CapabilityRequest::FileWrite {
        path: PathBuf::from("/tmp/u/data"),
    });
    let node_after = store
        .patch_node(
            &node_id,
            PatchNodeSpecRequest {
                granted_permissions: Some(node_grant),
                ..Default::default()
            },
        )
        .unwrap();
    let ws_after = node_after
        .spec
        .workspace_permissions
        .get("/tmp/u/ws")
        .expect("workspace entry should keep /tmp/u/data/locked/readme");
    assert_eq!(
        ws_after.file_read.as_ref().and_then(|r| r.allow.as_deref()),
        Some(&["/tmp/u/data/locked/readme".to_string()][..])
    );

    let sess_after = store
        .get_session(&SessionId::new("sess_write_prune"))
        .unwrap()
        .unwrap();
    assert!(sess_after.spec.permissions.is_empty());
}

#[test]
fn test_session_loads_recent_three_ancestor_session_ids() {
    let store = SqliteStore::open_in_memory().unwrap();
    let node_id = NodeId::new("node_anc_test");
    register_test_node(&store, "node_anc_test", vec!["gpt-4.1"], 30_000);

    let mk_spec = |sources: Vec<SessionSource>| SessionSpec {
        scheduling: SchedulingMode::Pinned {
            node_id: node_id.clone(),
            workspace_path: PathBuf::from("/tmp/u/ws"),
        },
        sources,
        producer: None,
        desired_phase: DesiredSessionPhase::Open,
        system_prompt: None,
        model: Some(ModelRequestSpec::new("gpt-4.1")),
        extensions: vec![],
        permissions: PermissionPolicyLayer::default(),
        extra_tmp_dirs: vec![],
        tolerations: vec![],
        local_dev_extensions: vec![],
    };

    // s0 (root) -> s1 (ContinuedFrom s0)
    store
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_anc_0")),
            labels: BTreeMap::new(),
            spec: mk_spec(vec![]),
            initial_message: Some(EnqueueSessionMessageRequest::from_text("seed s0")),
        })
        .unwrap();
    let (s1_resp, s1_dispatches) = store
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_anc_1")),
            labels: BTreeMap::new(),
            spec: mk_spec(vec![SessionSource {
                kind: SessionSourceKind::ContinuedFrom,
                session_id: SessionId::new("sess_anc_0"),
                from_context_pos: ContextPos::new(0),
                through_context_pos: ContextPos::new(0),
            }]),
            initial_message: Some(EnqueueSessionMessageRequest::from_text("seed s1")),
        })
        .unwrap();
    let act1_id = s1_resp.spawned_activation_id.unwrap();
    let act1_epoch = s1_dispatches[0].lease_epoch;

    // Compact s1 -> s2 with kept_from_pos = None (no ContinuedFrom source row, only compacted_from_session_id!)
    let (roll_s2, _) = store
        .rollover_compacted_session(RolloverCompactedSessionRequest {
            from_session_id: SessionId::new("sess_anc_1"),
            from_activation_id: act1_id,
            turn_id: None,
            lease_epoch: act1_epoch,
            summarized_through_pos: ContextPos::new(0),
            kept_from_pos: None,
            kept_through_pos: None,
            tokens_before: 400_000,
            compaction_prompt: "compact s1".to_string(),
            summary_text: "summary of s1".to_string(),
            compaction_usage: None,
        })
        .unwrap();
    let s2_id = SessionId::new(roll_s2.continued_session.metadata.id);
    assert_eq!(
        roll_s2.continued_session.status.ancestor_session_ids,
        vec![SessionId::new("sess_anc_1"), SessionId::new("sess_anc_0")]
    );

    // s2 -> s3 (ContinuedFrom s2, e.g. room switch) -> s4 (compacted from s3)
    let (s3_resp, s3_dispatches) = store
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_anc_3")),
            labels: BTreeMap::new(),
            spec: mk_spec(vec![SessionSource {
                kind: SessionSourceKind::ContinuedFrom,
                session_id: s2_id.clone(),
                from_context_pos: ContextPos::new(0),
                through_context_pos: ContextPos::new(0),
            }]),
            initial_message: Some(EnqueueSessionMessageRequest::from_text("seed s3")),
        })
        .unwrap();
    let act3_id = s3_resp.spawned_activation_id.unwrap();
    let act3_epoch = s3_dispatches[0].lease_epoch;
    let (roll_s4, _) = store
        .rollover_compacted_session(RolloverCompactedSessionRequest {
            from_session_id: SessionId::new("sess_anc_3"),
            from_activation_id: act3_id,
            turn_id: None,
            lease_epoch: act3_epoch,
            summarized_through_pos: ContextPos::new(0),
            kept_from_pos: None,
            kept_through_pos: None,
            tokens_before: 400_000,
            compaction_prompt: "compact s3".to_string(),
            summary_text: "summary of s3".to_string(),
            compaction_usage: None,
        })
        .unwrap();
    let s4_id = SessionId::new(roll_s4.continued_session.metadata.id);

    // s4 must carry ONLY the most recent 3 working ancestors [s3, s2, s1], omitting s0 & compaction workers!
    let expected = vec![
        SessionId::new("sess_anc_3"),
        s2_id,
        SessionId::new("sess_anc_1"),
    ];
    assert_eq!(
        roll_s4.continued_session.status.ancestor_session_ids,
        expected
    );
    let reloaded = store.get_session(&s4_id).unwrap().unwrap();
    assert_eq!(reloaded.status.ancestor_session_ids, expected);
    let listed = store.list_sessions().unwrap();
    let s4_listed = listed
        .into_iter()
        .find(|s| s.metadata.id == s4_id.as_str())
        .unwrap();
    assert_eq!(s4_listed.status.ancestor_session_ids, expected);
}

#[test]
fn test_taints_and_tolerations_scheduling_and_no_execute_eviction() {
    let store = SqliteStore::open_in_memory().unwrap();
    let mut reconcile_rx = store.subscribe_reconciles();

    // 1. Register main clean node & parallel tainted node (NoSchedule) + soft-tainted node (PreferNoSchedule)
    let mut exp_labels = BTreeMap::new();
    exp_labels.insert(
        "ragents.io/parallel-profile".to_string(),
        "exp-1".to_string(),
    );
    store
        .register_node_with_models_taints_and_running_activations(
            NodeId::new("node_exp_1"),
            "host".into(),
            "linux".into(),
            "x86_64".into(),
            exp_labels,
            vec![Taint::new(
                "ragents.io/parallel",
                Some("exp-1".into()),
                TaintEffect::NoSchedule,
            )],
            vec!["gpt-4.1".into()],
            false,
            Some("gpt-4.1".into()),
            None,
            PermissionPolicyLayer::default(),
            vec![],
            vec!["/tmp".into()],
            4,
            30_000,
            None,
        )
        .unwrap();

    store
        .register_node_with_models_taints_and_running_activations(
            NodeId::new("node_prefer_avoid"),
            "host".into(),
            "linux".into(),
            "x86_64".into(),
            BTreeMap::new(),
            vec![Taint::new(
                "ragents.io/cost",
                Some("high".into()),
                TaintEffect::PreferNoSchedule,
            )],
            vec!["gpt-4.1".into()],
            false,
            Some("gpt-4.1".into()),
            None,
            PermissionPolicyLayer::default(),
            vec![],
            vec!["/tmp".into()],
            4,
            30_000,
            None,
        )
        .unwrap();

    // Untolerated Floating session skips node_exp_1 (NoSchedule) and falls onto node_prefer_avoid
    let (s_normal, disp_normal) = store
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_taint_normal")),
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
            initial_message: Some(EnqueueSessionMessageRequest::from_text("hello")),
        })
        .unwrap();
    assert_eq!(disp_normal.len(), 1);
    assert_eq!(disp_normal[0].node_id, NodeId::new("node_prefer_avoid"));

    // Clean node registers -> new untolerated session prefers clean node over PreferNoSchedule node
    register_test_node(&store, "node_clean", vec!["gpt-4.1"], 30_000);
    let (_s_clean, disp_clean) = store
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_taint_clean")),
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
            initial_message: Some(EnqueueSessionMessageRequest::from_text("prefer clean")),
        })
        .unwrap();
    assert_eq!(disp_clean.len(), 1);
    assert_eq!(disp_clean[0].node_id, NodeId::new("node_clean"));

    // Experimental session with matching node_selector + toleration lands on node_exp_1
    let mut sel = BTreeMap::new();
    sel.insert(
        "ragents.io/parallel-profile".to_string(),
        "exp-1".to_string(),
    );
    let (s_exp, disp_exp) = store
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_taint_exp")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Floating { node_selector: sel },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: None,
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![
                    parse_toleration_str("ragents.io/parallel=exp-1:no_schedule").unwrap(),
                ],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text("run exp")),
        })
        .unwrap();
    assert_eq!(disp_exp.len(), 1);
    assert_eq!(disp_exp[0].node_id, NodeId::new("node_exp_1"));

    // Compaction preserves tolerations on both compaction_session and continued_session
    let (roll, _) = store
        .rollover_compacted_session(RolloverCompactedSessionRequest {
            from_session_id: SessionId::new(s_exp.session.metadata.id.clone()),
            from_activation_id: s_exp.spawned_activation_id.unwrap(),
            turn_id: None,
            lease_epoch: disp_exp[0].lease_epoch,
            summarized_through_pos: ContextPos::new(0),
            kept_from_pos: None,
            kept_through_pos: None,
            tokens_before: 1000,
            compaction_prompt: "compact".into(),
            summary_text: "summary".into(),
            compaction_usage: None,
        })
        .unwrap();
    assert_eq!(
        roll.continued_session.spec.tolerations,
        s_exp.session.spec.tolerations
    );

    // Untolerated NoExecute taint evicts running/scheduled activation on node_prefer_avoid
    let norm_act_id = s_normal.spawned_activation_id.unwrap();
    store
        .patch_node(
            &NodeId::new("node_prefer_avoid"),
            PatchNodeSpecRequest {
                taints: Some(vec![Taint::new("drain", None, TaintEffect::NoExecute)]),
                ..Default::default()
            },
        )
        .unwrap();
    let act_after = store.get_activation(&norm_act_id).unwrap().unwrap();
    assert_eq!(act_after.status.phase, ActivationPhase::Cancelling);
    assert_eq!(
        act_after.spec.desired_phase,
        DesiredActivationPhase::Cancelled
    );
    let notice = reconcile_rx
        .try_recv()
        .expect("expected NoExecute reconcile notice");
    assert_eq!(notice.activation_id, norm_act_id);
    assert_eq!(notice.desired_phase, DesiredActivationPhase::Cancelled);
}

#[test]
fn test_full_context_preserves_historical_images_and_usage_anchor() {
    let store = SqliteStore::open_in_memory().expect("open store");
    register_test_node(&store, "node_img", vec!["gpt-4.1"], 60_000);

    let img_user = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==";
    let img_tool = "data:image/webp;base64,UklGRh4AAABXRUJQVlA4TBEAAAAvAAAAAAfQ//73v/+BiOh/AAA=";

    let (created, dispatches) = store
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_img_hist")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_img"),
                    workspace_path: PathBuf::from("/tmp/ws_img"),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: Some("prompt".to_string()),
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest {
                content: vec![
                    openresponses_rust::MessageContent::InputText {
                        text: "Turn 1 image".to_string(),
                    },
                    openresponses_rust::MessageContent::InputImage {
                        image_url: Some(img_user.to_string()),
                        detail: openresponses_rust::ImageDetail::Auto,
                    },
                ],
                tool_policy: QueueToolPolicy::default(),
                metadata: BTreeMap::new(),
                model_override: None,
            }),
        })
        .expect("create session");

    let sess_id = SessionId::new(created.session.metadata.id);
    let act_1 = created.spawned_activation_id.unwrap();
    let epoch_1 = dispatches[0].lease_epoch;
    store
        .accept_activation(
            &sess_id,
            &act_1,
            epoch_1,
            ConfigRevision::new_merged("p".into(), ModelRequestSpec::new("gpt-4.1"), vec![]),
            PermissionSnapshot::from_effective_policy(PermissionPolicyLayer::default()),
        )
        .unwrap();

    // Commit tool call + tool output containing an image + final TurnCompleted with Usage
    store
        .commit_batch(
            &sess_id,
            &act_1,
            epoch_1,
            ItemBatchKind::ModelOutput,
            Some(TurnId::new("t1")),
            Some("r1".into()),
            vec![Item::FunctionCall {
                id: Some("fc1".into()),
                call_id: "c1".into(),
                name: "view_image".into(),
                arguments: r#"{"path":"a.png"}"#.into(),
                status: None,
            }],
            BatchCompanionEvent::TurnCompleted {
                response_id: Some("r1".into()),
                usage: None,
                duration_ms: Some(10),
            },
        )
        .unwrap();

    store
        .commit_batch(
            &sess_id,
            &act_1,
            epoch_1,
            ItemBatchKind::ToolOutput,
            Some(TurnId::new("t1")),
            None,
            vec![Item::FunctionCallOutput {
                id: None,
                call_id: "c1".into(),
                output: openresponses_rust::FunctionOutput::Content(vec![
                    openresponses_rust::MessageContent::InputText {
                        text: "Image loaded".into(),
                    },
                    openresponses_rust::MessageContent::InputImage {
                        image_url: Some(img_tool.to_string()),
                        detail: openresponses_rust::ImageDetail::Auto,
                    },
                ]),
                status: None,
            }],
            BatchCompanionEvent::ToolCallFinished {
                call_id: "c1".into(),
                name: "view_image".into(),
                success: true,
                duration_ms: 5,
                view_mode_placeholder: Some("[omitted]".into()),
            },
        )
        .unwrap();

    // Turn 2 of Activation 1 finishes with real API Usage after 3 items (user + fc + tool_out)
    store
        .commit_batch(
            &sess_id,
            &act_1,
            epoch_1,
            ItemBatchKind::ModelOutput,
            Some(TurnId::new("t2")),
            Some("r2".into()),
            vec![Item::assistant_message("Seen both images.")],
            BatchCompanionEvent::TurnCompleted {
                response_id: Some("r2".into()),
                usage: Some(openresponses_rust::Usage {
                    input_tokens: 1234,
                    output_tokens: 56,
                    total_tokens: 1290,
                    input_tokens_details: openresponses_rust::InputTokensDetails {
                        cached_tokens: 0,
                    },
                    output_tokens_details: openresponses_rust::OutputTokensDetails {
                        reasoning_tokens: 0,
                    },
                }),
                duration_ms: Some(15),
            },
        )
        .unwrap();

    store
        .complete_activation(
            &sess_id,
            &act_1,
            epoch_1,
            Some(TurnId::new("t2")),
            ActivationTerminalOutcome::Succeeded { usage: None },
        )
        .unwrap();

    let sess_after_act1 = store.get_session(&sess_id).unwrap().unwrap();
    let anchor = sess_after_act1
        .status
        .latest_usage
        .expect("latest_usage must be persisted");
    assert_eq!(anchor.input_tokens, 1234);
    assert_eq!(anchor.output_tokens, 56);
    assert_eq!(anchor.total_tokens, 1290);
    assert_eq!(anchor.anchor_item_count, 3);

    // Enqueue Activation 2 with a new user message; verify Full context keeps ALL historical images
    // (preserving KV prefix) AND begin_turn returns the persisted SessionUsageAnchor!
    let (enq2, disp2) = store
        .enqueue_session_message(
            &sess_id,
            QueueKind::Pending,
            EnqueueSessionMessageRequest::from_text("Follow-up question on the same image"),
        )
        .unwrap();
    let act_2 = enq2.spawned_activation_id.unwrap();
    let epoch_2 = disp2[0].lease_epoch;
    store
        .accept_activation(
            &sess_id,
            &act_2,
            epoch_2,
            ConfigRevision::new_merged("p".into(), ModelRequestSpec::new("gpt-4.1"), vec![]),
            PermissionSnapshot::from_effective_policy(PermissionPolicyLayer::default()),
        )
        .unwrap();

    let (_drained, effective_items, returned_anchor) = store
        .begin_turn(&sess_id, &act_2, epoch_2, TurnId::new("t_a2_1"), true)
        .unwrap();
    assert_eq!(returned_anchor, Some(anchor));
    let items_json = serde_json::to_string(&effective_items.unwrap()).unwrap();
    assert!(
        items_json.contains(img_user),
        "historical user InputImage must NOT be stripped in Full context"
    );
    assert!(
        items_json.contains(img_tool),
        "historical tool_output InputImage must NOT be stripped in Full context"
    );
}
