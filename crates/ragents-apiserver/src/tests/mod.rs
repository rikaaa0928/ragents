use super::*;
use chrono::{Duration, Utc};
use openresponses_rust::Item;
use ragents_protocol::*;
use std::collections::BTreeMap;
use std::path::PathBuf;

fn register_test_node(
    store: &SqliteStore,
    node_id: &str,
    models: Vec<&str>,
    lease_ttl_ms: u64,
) -> (Node, Vec<ScheduledDispatch>) {
    store
        .register_node(
            NodeId::new(node_id),
            format!("{node_id}.local"),
            "macos".to_string(),
            "aarch64".to_string(),
            BTreeMap::new(),
            models.into_iter().map(String::from).collect(),
            Some("gpt-4.1".to_string()),
            vec![],
            4,
            lease_ttl_ms,
        )
        .expect("register node")
}

#[test]
fn test_pinned_session_never_migrates_across_nodes() {
    let store = SqliteStore::open_in_memory().expect("open store");
    register_test_node(&store, "node_a", vec!["gpt-4.1"], 10_000);
    register_test_node(&store, "node_b", vec!["gpt-4.1"], 60_000);

    let (created, dispatches) = store
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_pinned_1")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_a"),
                    workspace_path: PathBuf::from("/tmp/workspace/proj"),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: Some("Pinned prompt".to_string()),
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text("edit main.rs")),
        })
        .expect("create pinned session");

    assert_eq!(dispatches.len(), 1);
    assert_eq!(dispatches[0].node_id, NodeId::new("node_a"));
    let act_id = created.spawned_activation_id.expect("spawned activation");

    let future_time = Utc::now() + Duration::seconds(20);
    let rescheduled = store
        .patrol_expired_leases(future_time)
        .expect("patrol leases");

    assert!(rescheduled.is_empty());
    let act = store.get_activation(&act_id).unwrap().unwrap();
    assert_eq!(act.status.phase, ActivationPhase::Interrupted);

    // Enqueue a pending message while node_a is NotReady -> stays in Pending queue without migrating to node_b
    let (enq2, dispatches2) = store
        .enqueue_session_message(
            &SessionId::new("sess_pinned_1"),
            QueueKind::Pending,
            EnqueueSessionMessageRequest::from_text("try again"),
        )
        .expect("enqueue second message");
    assert!(dispatches2.is_empty());
    assert!(enq2.spawned_activation_id.is_none());
    assert_eq!(enq2.pending_count, 1);
}

#[test]
fn test_floating_session_failover_and_fencing_token() {
    let store = SqliteStore::open_in_memory().expect("open store");
    register_test_node(&store, "node_a", vec!["claude-sonnet-4"], 10_000);

    let (created, dispatches) = store
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_float_1")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Floating {
                    node_selector: BTreeMap::new(),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: None,
                model: Some(ModelRequestSpec::new("claude-sonnet-4")),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text("analyze algorithm")),
        })
        .expect("create floating session");

    assert_eq!(dispatches.len(), 1);
    assert_eq!(dispatches[0].node_id, NodeId::new("node_a"));
    assert_eq!(dispatches[0].lease_epoch, LeaseEpoch::new(1));
    let act_id = created.spawned_activation_id.expect("spawned activation");

    register_test_node(&store, "node_b", vec!["claude-sonnet-4"], 120_000);
    let future_time = Utc::now() + Duration::seconds(20);
    let failover_dispatches = store
        .patrol_expired_leases(future_time)
        .expect("patrol expired node_a");

    assert_eq!(failover_dispatches.len(), 1);
    assert_eq!(failover_dispatches[0].node_id, NodeId::new("node_b"));
    let new_epoch = failover_dispatches[0].lease_epoch;
    assert!(new_epoch.value() > 1);

    let stale_err = store
        .commit_batch(
            &SessionId::new("sess_float_1"),
            &act_id,
            LeaseEpoch::new(1),
            ItemBatchKind::ModelOutput,
            Some(TurnId::new("turn_1")),
            Some("resp_stale".to_string()),
            vec![Item::assistant_message("zombie output")],
            BatchCompanionEvent::TurnCompleted {
                response_id: Some("resp_stale".to_string()),
                usage: None,
                duration_ms: None,
            },
        )
        .expect_err("stale lease_epoch must fail");
    assert!(matches!(stale_err, StoreError::StaleLeaseEpoch { .. }));

    let cfg = ConfigRevision::new_merged(
        "Default prompt".to_string(),
        ModelRequestSpec::new("claude-sonnet-4"),
        vec![],
    );
    let perm = PermissionSnapshot::from_effective_policy(PermissionPolicyLayer::default());
    store
        .accept_activation(
            &SessionId::new("sess_float_1"),
            &act_id,
            new_epoch,
            cfg,
            perm,
        )
        .expect("node_b accept activation");

    store
        .commit_batch(
            &SessionId::new("sess_float_1"),
            &act_id,
            new_epoch,
            ItemBatchKind::ModelOutput,
            Some(TurnId::new("turn_1")),
            Some("resp_ok".to_string()),
            vec![Item::assistant_message("completed on node_b")],
            BatchCompanionEvent::TurnCompleted {
                response_id: Some("resp_ok".to_string()),
                usage: None,
                duration_ms: None,
            },
        )
        .expect("node_b commit batch");

    let (completed_act, _) = store
        .complete_activation(
            &SessionId::new("sess_float_1"),
            &act_id,
            new_epoch,
            Some(TurnId::new("turn_1")),
            ActivationTerminalOutcome::Succeeded { usage: None },
        )
        .expect("node_b complete activation");
    assert_eq!(completed_act.status.phase, ActivationPhase::Succeeded);
}

#[test]
fn test_cross_session_source_lineage_context_resolution() {
    let store = SqliteStore::open_in_memory().expect("open store");
    register_test_node(&store, "node_a", vec!["gpt-4.1"], 60_000);

    let (parent_res, dispatches) = store
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_parent")),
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
            initial_message: Some(EnqueueSessionMessageRequest::from_text("turn 1 user")),
        })
        .expect("create parent");

    let act_id = parent_res.spawned_activation_id.expect("parent activation");
    let epoch = dispatches[0].lease_epoch;
    store
        .commit_batch(
            &SessionId::new("sess_parent"),
            &act_id,
            epoch,
            ItemBatchKind::ModelOutput,
            Some(TurnId::new("t1")),
            Some("r1".to_string()),
            vec![Item::assistant_message("turn 1 assistant")],
            BatchCompanionEvent::TurnCompleted {
                response_id: Some("r1".to_string()),
                usage: None,
                duration_ms: None,
            },
        )
        .expect("commit parent output");

    let (_child_res, _) = store
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_child")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Floating {
                    node_selector: BTreeMap::new(),
                },
                sources: vec![SessionSource {
                    kind: SessionSourceKind::ForkedFrom,
                    session_id: SessionId::new("sess_parent"),
                    from_context_pos: ContextPos::new(0),
                    through_context_pos: ContextPos::new(1),
                }],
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
            initial_message: Some(EnqueueSessionMessageRequest::from_text("child follow-up")),
        })
        .expect("create child session");

    let child_ctx = store
        .read_effective_context(&SessionId::new("sess_child"))
        .expect("read child effective context");
    assert_eq!(child_ctx.effective_items.len(), 3);
}

#[test]
fn test_deferred_queued_activation_batch_and_atomic_withdrawal() {
    let store = SqliteStore::open_in_memory().expect("open store");
    register_test_node(&store, "node_a", vec!["gpt-4.1"], 60_000);

    let (created, dispatches) = store
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_withdraw_1")),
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
            initial_message: Some(EnqueueSessionMessageRequest::from_text("turn 1 running")),
        })
        .expect("create session");

    let act1_id = created.spawned_activation_id.expect("spawned activation");
    let epoch1 = dispatches[0].lease_epoch;

    // Enqueue 3 pending messages while act1 is still active: [p1 (muted), p2 (to withdraw), p3 (normal)]
    let (p1, d1) = store
        .enqueue_session_message(
            &SessionId::new("sess_withdraw_1"),
            QueueKind::Pending,
            EnqueueSessionMessageRequest {
                content: vec![openresponses_rust::MessageContent::InputText {
                    text: "pending 1 muted".to_string(),
                }],
                tool_policy: QueueToolPolicy::with_disabled(["chatroom_speak".to_string()]),
                metadata: BTreeMap::new(),
                model_override: None,
            },
        )
        .expect("enqueue p1");
    assert!(d1.is_empty());
    let (p2, _) = store
        .enqueue_session_message(
            &SessionId::new("sess_withdraw_1"),
            QueueKind::Pending,
            EnqueueSessionMessageRequest::from_text("pending 2 to withdraw"),
        )
        .expect("enqueue p2");
    let (p3, _) = store
        .enqueue_session_message(
            &SessionId::new("sess_withdraw_1"),
            QueueKind::Pending,
            EnqueueSessionMessageRequest {
                content: vec![openresponses_rust::MessageContent::InputText {
                    text: "pending 3 enabled".to_string(),
                }],
                tool_policy: QueueToolPolicy::with_enabled(["chatroom_speak".to_string()]),
                metadata: BTreeMap::new(),
                model_override: None,
            },
        )
        .expect("enqueue p3");
    assert_eq!(p3.pending_count, 3);

    // While pending, their inputs must NOT be in effective_items yet!
    let ctx_while_queued = store
        .read_effective_context(&SessionId::new("sess_withdraw_1"))
        .expect("read context");
    assert_eq!(ctx_while_queued.effective_items.len(), 1);

    // Withdraw p2 atomically
    let withdrawn = store
        .withdraw_session_queue_message(&SessionId::new("sess_withdraw_1"), p2.message.id)
        .expect("withdraw pending p2");
    assert_eq!(withdrawn.pending_count, 2);

    // Also test realtime message enqueue + withdraw before drain
    let (rt_pushed, _) = store
        .enqueue_session_message(
            &SessionId::new("sess_withdraw_1"),
            QueueKind::Realtime,
            EnqueueSessionMessageRequest::from_text("urgent realtime"),
        )
        .expect("enqueue realtime");
    assert_eq!(rt_pushed.realtime_count, 1);

    let rt_withdrawn = store
        .withdraw_session_queue_message(&SessionId::new("sess_withdraw_1"), rt_pushed.message.id)
        .expect("withdraw realtime");
    assert_eq!(rt_withdrawn.realtime_count, 0);

    let (drained, _) = store
        .drain_realtime_messages(&SessionId::new("sess_withdraw_1"), &act1_id, epoch1, None)
        .expect("drain realtime");
    assert!(drained.items.is_empty());

    // Complete act1 -> MUST pop ONLY head 1 (`p1`) with `disabled_tools: ["chatroom_speak"]`, leaving `p3` queued!
    let (_, next_dispatches_1) = store
        .complete_activation(
            &SessionId::new("sess_withdraw_1"),
            &act1_id,
            epoch1,
            None,
            ActivationTerminalOutcome::Succeeded { usage: None },
        )
        .expect("complete act1");
    assert_eq!(next_dispatches_1.len(), 1);
    assert_eq!(
        next_dispatches_1[0].activation.spec.tool_policy,
        p1.message.tool_policy
    );
    let q_after_act1 = store
        .list_session_queues(&SessionId::new("sess_withdraw_1"))
        .expect("list queues");
    assert_eq!(q_after_act1.pending.len(), 1);
    assert_eq!(q_after_act1.pending[0].id, p3.message.id);

    // Complete act2 (`p1`) -> MUST pop `p3` WITHOUT inheriting `p1`'s disabled_tools!
    let act2_id = ActivationId::new(next_dispatches_1[0].activation.metadata.id.clone());
    let epoch2 = next_dispatches_1[0].lease_epoch;
    let (_, next_dispatches_2) = store
        .complete_activation(
            &SessionId::new("sess_withdraw_1"),
            &act2_id,
            epoch2,
            None,
            ActivationTerminalOutcome::Succeeded { usage: None },
        )
        .expect("complete act2");
    assert_eq!(next_dispatches_2.len(), 1);
    assert!(next_dispatches_2[0]
        .activation
        .spec
        .tool_policy
        .disabled_tools
        .is_empty());
    let q_after_act2 = store
        .list_session_queues(&SessionId::new("sess_withdraw_1"))
        .expect("list queues");
    assert!(q_after_act2.pending.is_empty());
    assert!(q_after_act2.realtime.is_empty());
}

#[test]
fn test_running_activation_grace_period_and_reconnect_reconciliation() {
    let store = SqliteStore::open_in_memory().expect("open store");
    register_test_node(&store, "node_wan", vec!["gpt-4.1"], 10_000);

    let (created, dispatches) = store
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_wan_1")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_wan"),
                    workspace_path: PathBuf::from("/tmp/workspace/wan"),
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
            initial_message: Some(EnqueueSessionMessageRequest::from_text("long running task")),
        })
        .expect("create session");

    let act_id = created.spawned_activation_id.expect("spawned activation");
    let epoch1 = dispatches[0].lease_epoch;

    let cfg = ConfigRevision::new_merged(
        "prompt".to_string(),
        ModelRequestSpec::new("gpt-4.1"),
        vec![],
    );
    let perm = PermissionSnapshot::from_effective_policy(PermissionPolicyLayer::default());
    store
        .accept_activation(&SessionId::new("sess_wan_1"), &act_id, epoch1, cfg, perm)
        .expect("accept activation");

    // 1. After 20s (lease expired, within 5-minute running grace period):
    // Node becomes NotReady, but Running activation stays Running!
    let t_blip = Utc::now() + Duration::seconds(20);
    store
        .patrol_expired_leases(t_blip)
        .expect("patrol at 20s blip");
    let node = store.get_node(&NodeId::new("node_wan")).unwrap().unwrap();
    assert_eq!(node.status.phase, NodePhase::NotReady);
    let act = store.get_activation(&act_id).unwrap().unwrap();
    assert_eq!(act.status.phase, ActivationPhase::Running);
    assert_eq!(act.status.lease_epoch, epoch1);

    // 2. Node reconnects and still reports `act_id` in `running_activation_ids`:
    // Node returns to Ready and activation remains Running with original lease_epoch.
    store
        .register_node_with_running_activations(
            NodeId::new("node_wan"),
            "node_wan.local".to_string(),
            "macos".to_string(),
            "aarch64".to_string(),
            BTreeMap::new(),
            vec!["gpt-4.1".to_string()],
            Some("gpt-4.1".to_string()),
            None,
            PermissionPolicyLayer::default(),
            vec![],
            vec!["/tmp".to_string()],
            4,
            10_000,
            Some(vec![act_id.clone()]),
        )
        .expect("reconnect with running act_id");
    let act_after_reconnect = store.get_activation(&act_id).unwrap().unwrap();
    assert_eq!(act_after_reconnect.status.phase, ActivationPhase::Running);
    assert_eq!(act_after_reconnect.status.lease_epoch, epoch1);

    // 3. Node restarts and registers with empty `running_activation_ids`:
    // Activation is immediately marked Interrupted without waiting for grace timeout.
    store
        .register_node_with_running_activations(
            NodeId::new("node_wan"),
            "node_wan.local".to_string(),
            "macos".to_string(),
            "aarch64".to_string(),
            BTreeMap::new(),
            vec!["gpt-4.1".to_string()],
            Some("gpt-4.1".to_string()),
            None,
            PermissionPolicyLayer::default(),
            vec![],
            vec!["/tmp".to_string()],
            4,
            10_000,
            Some(vec![]),
        )
        .expect("reconnect after daemon restart");
    let act_after_restart = store.get_activation(&act_id).unwrap().unwrap();
    assert_eq!(act_after_restart.status.phase, ActivationPhase::Interrupted);
}

#[test]
fn test_context_and_events_full_vs_view_mode_placeholders() {
    let store = SqliteStore::open_in_memory().expect("open store");
    register_test_node(&store, "node_view", vec!["gpt-4.1"], 10_000);

    let sess_id = SessionId::new("sess_view_1");
    let (created, dispatches) = store
        .create_session(CreateSessionRequest {
            session_id: Some(sess_id.clone()),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_view"),
                    workspace_path: PathBuf::from("/tmp/workspace/view"),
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
            initial_message: Some(EnqueueSessionMessageRequest::from_text("inspect image")),
        })
        .expect("create session");

    let act_id = created.spawned_activation_id.expect("spawned activation");
    let epoch = dispatches[0].lease_epoch;
    let cfg = ConfigRevision::new_merged(
        "prompt".to_string(),
        ModelRequestSpec::new("gpt-4.1"),
        vec![],
    );
    let perm = PermissionSnapshot::from_effective_policy(PermissionPolicyLayer::default());
    store
        .accept_activation(&sess_id, &act_id, epoch, cfg, perm)
        .expect("accept activation");

    let placeholder = "[图片数据已在视图模式中省略 (view_image)]".to_string();
    let tool_output_item = Item::FunctionCallOutput {
        id: None,
        call_id: "call_img_1".to_string(),
        output: openresponses_rust::FunctionOutput::Content(vec![
            openresponses_rust::MessageContent::InputText {
                text: "Image loaded: /tmp/test.png (1024x1024)".to_string(),
            },
            openresponses_rust::MessageContent::InputImage {
                image_url: Some("data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==".to_string()),
                detail: openresponses_rust::ImageDetail::Auto,
            },
        ]),
        status: None,
    };

    store
        .commit_batch(
            &sess_id,
            &act_id,
            epoch,
            ItemBatchKind::ToolOutput,
            Some(TurnId::new("turn_1")),
            None,
            vec![tool_output_item],
            BatchCompanionEvent::ToolCallFinished {
                call_id: "call_img_1".to_string(),
                name: "view_image".to_string(),
                success: true,
                duration_ms: 12,
                view_mode_placeholder: Some(placeholder.clone()),
            },
        )
        .expect("commit tool output batch");

    // 1. Full mode preserves the InputImage data URL and returns local_batches
    let full_ctx = store
        .read_effective_context_with_options(&sess_id, ContentFetchMode::Full, true)
        .expect("read full context");
    assert_eq!(full_ctx.local_batches.len(), 2);
    let full_json = serde_json::to_string(&full_ctx).unwrap();
    assert!(full_json.contains("data:image/png;base64,"));

    // 2. View mode replaces InputImage with placeholder while preserving InputText metadata, and omits local_batches when requested
    let view_ctx = store
        .read_effective_context_with_options(&sess_id, ContentFetchMode::View, false)
        .expect("read view context");
    assert!(view_ctx.local_batches.is_empty());
    let view_json = serde_json::to_string(&view_ctx).unwrap();
    assert!(!view_json.contains("data:image/png;base64,"));
    assert!(view_json.contains("Image loaded: /tmp/test.png (1024x1024)"));
    assert!(view_json.contains(&placeholder));

    // 3. Events in View mode also replace tool output with placeholder
    let view_events = store
        .read_events_after_with_mode(Some(&sess_id), 0, ContentFetchMode::View)
        .expect("read view events");
    let view_events_json = serde_json::to_string(&view_events).unwrap();
    assert!(!view_events_json.contains("data:image/png;base64,"));
    assert!(view_events_json.contains(&placeholder));
}

mod extensions_registry;
mod models_and_nodes;
mod permissions_and_taints;
mod tunnel;
