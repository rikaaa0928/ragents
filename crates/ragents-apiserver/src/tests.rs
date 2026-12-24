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

#[tokio::test]
async fn test_cluster_model_catalog_discovery_node_merge_and_refresh() {
    use crate::models::{ApiserverConfig, ApiserverProviderConfig, ClusterModelCatalog};
    use crate::server::{serve_tcp, ApiServerState};
    use axum::{http::StatusCode, routing::get, Json, Router};
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    use tokio::net::TcpListener;
    use tokio_util::sync::CancellationToken;

    let call_count = Arc::new(AtomicUsize::new(0));
    let counter = call_count.clone();
    let mock_router = Router::new().route(
        "/v1/models",
        get(move || {
            let n = counter.fetch_add(1, Ordering::SeqCst);
            async move {
                match n {
                    0 => Ok(Json(serde_json::json!({
                        "data": [
                            { "id": "cluster-alpha", "owned_by": "rosetta", "capabilities": ["reasoning"] },
                            { "id": "cluster-beta", "owned_by": "rosetta" }
                        ]
                    }))),
                    1 => Ok(Json(serde_json::json!({
                        "data": [
                            { "id": "cluster-alpha", "owned_by": "rosetta", "capabilities": ["reasoning"] },
                            { "id": "cluster-beta", "owned_by": "rosetta" },
                            { "id": "cluster-gamma", "owned_by": "rosetta" }
                        ]
                    }))),
                    _ => Err((StatusCode::INTERNAL_SERVER_ERROR, "upstream down")),
                }
            }
        }),
    );

    let mock_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = mock_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(mock_listener, mock_router).await;
    });

    let apiserver_cfg = ApiserverConfig {
        auto_discover_models: true,
        default_model: Some("cluster-alpha".to_string()),
        providers: vec![ApiserverProviderConfig {
            name: Some("mock-rosetta".to_string()),
            base_url: format!("http://{mock_addr}"),
            api_key: Some("sk-cluster-secret".to_string()),
            api_key_env: None,
            extra_headers: BTreeMap::new(),
            default_temperature: Some(0.2),
            default_max_output_tokens: Some(4096),
        }],
        models: BTreeMap::new(),
        extensions: Default::default(),
    };
    let catalog = Arc::new(ClusterModelCatalog::from_config(apiserver_cfg));
    let store = SqliteStore::open_in_memory().unwrap();
    catalog
        .refresh(Some(&store))
        .await
        .expect("initial refresh");

    // Node 1 inherits cluster models; Node 2 keeps only local models (plus overrides cluster-alpha? No, isolate Node 2).
    store
        .register_node_with_models_and_running_activations(
            NodeId::new("node_cluster_inherit"),
            "host1".to_string(),
            "linux".to_string(),
            "aarch64".to_string(),
            BTreeMap::new(),
            vec![],
            true,
            None,
            None,
            PermissionPolicyLayer::default(),
            vec![],
            vec!["/tmp".to_string()],
            4,
            10_000,
            None,
        )
        .unwrap();

    store
        .register_node_with_models_and_running_activations(
            NodeId::new("node_isolated_local"),
            "host2".to_string(),
            "linux".to_string(),
            "x86_64".to_string(),
            BTreeMap::new(),
            vec!["local-rocm".to_string()],
            false,
            Some("local-rocm".to_string()),
            None,
            PermissionPolicyLayer::default(),
            vec![],
            vec!["/tmp".to_string()],
            4,
            10_000,
            None,
        )
        .unwrap();

    let node1 = store
        .get_node(&NodeId::new("node_cluster_inherit"))
        .unwrap()
        .unwrap();
    assert_eq!(
        node1.status.supported_models,
        vec!["cluster-alpha".to_string(), "cluster-beta".to_string()]
    );
    assert_eq!(node1.status.default_model.as_deref(), Some("cluster-alpha"));

    let node2 = store
        .get_node(&NodeId::new("node_isolated_local"))
        .unwrap()
        .unwrap();
    assert_eq!(
        node2.status.supported_models,
        vec!["local-rocm".to_string()]
    );
    assert_eq!(node2.status.default_model.as_deref(), Some("local-rocm"));

    let state = ApiServerState::new_with_catalog(store.clone(), 10_000, catalog.clone());
    let server_cancel = CancellationToken::new();
    let api_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api_addr = serve_tcp(api_listener, state, server_cancel.clone())
        .await
        .unwrap();

    let http = reqwest::Client::new();
    let initial: ClusterModelsResponse = http
        .get(format!("http://{api_addr}/api/v1/models"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(initial.default_model.as_deref(), Some("cluster-alpha"));
    assert_eq!(initial.models.len(), 3);
    let alpha = initial
        .models
        .iter()
        .find(|m| m.id == "cluster-alpha")
        .unwrap();
    assert_eq!(alpha.source, ClusterModelSource::Cluster);
    assert_eq!(
        alpha.available_on_nodes,
        vec![NodeId::new("node_cluster_inherit")]
    );
    assert!(alpha.is_default);
    let local_m = initial
        .models
        .iter()
        .find(|m| m.id == "local-rocm")
        .unwrap();
    assert_eq!(local_m.source, ClusterModelSource::NodeLocal);
    assert_eq!(
        local_m.available_on_nodes,
        vec![NodeId::new("node_isolated_local")]
    );

    // Trigger refresh -> discovers cluster-gamma and propagates to node1!
    let refreshed: ClusterModelsResponse = http
        .post(format!("http://{api_addr}/api/v1/models/refresh"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(refreshed.models.iter().any(|m| m.id == "cluster-gamma"));
    let node1_after = store
        .get_node(&NodeId::new("node_cluster_inherit"))
        .unwrap()
        .unwrap();
    assert!(node1_after
        .status
        .supported_models
        .contains(&"cluster-gamma".to_string()));

    // Refresh failure returns 502 while preserving cached catalog!
    let fail_resp = http
        .post(format!("http://{api_addr}/api/v1/models/refresh"))
        .send()
        .await
        .unwrap();
    assert_eq!(fail_resp.status(), reqwest::StatusCode::BAD_GATEWAY);

    let after_fail: ClusterModelsResponse = http
        .get(format!("http://{api_addr}/api/v1/models"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(after_fail.last_error.is_some());
    assert!(after_fail.models.iter().any(|m| m.id == "cluster-gamma"));

    server_cancel.cancel();
}

#[tokio::test]
async fn test_delete_disconnected_node_guards() {
    use crate::server::{serve_tcp, ApiServerState};
    use tokio::net::TcpListener;
    use tokio_util::sync::CancellationToken;

    let store = SqliteStore::open_in_memory().unwrap();
    register_test_node(&store, "node_evict", vec!["gpt-4.1"], 5_000);

    let state = ApiServerState::new(store.clone(), 5_000);
    let cancel = CancellationToken::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = serve_tcp(listener, state, cancel.clone()).await.unwrap();
    let http = reqwest::Client::new();

    // 1. Ready node cannot be deleted (409 Conflict)
    let ready_del = http
        .delete(format!("http://{addr}/api/v1/nodes/node_evict"))
        .send()
        .await
        .unwrap();
    assert_eq!(ready_del.status(), reqwest::StatusCode::CONFLICT);

    // Create a Pinned session bound to node_evict
    let sess_id = SessionId::new("sess_pinned_evict");
    store
        .create_session(CreateSessionRequest {
            session_id: Some(sess_id.clone()),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_evict"),
                    workspace_path: PathBuf::from("/tmp/ws_evict"),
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
            initial_message: None,
        })
        .unwrap();

    // Patrol lease expiration -> marks node_evict NotReady
    store
        .patrol_expired_leases(Utc::now() + chrono::Duration::seconds(30))
        .unwrap();
    let node_after_patrol = store.get_node(&NodeId::new("node_evict")).unwrap().unwrap();
    assert_eq!(node_after_patrol.status.phase, NodePhase::NotReady);

    // 2. NotReady node with open pinned session cannot be deleted (409 Conflict)
    let pinned_del = http
        .delete(format!("http://{addr}/api/v1/nodes/node_evict"))
        .send()
        .await
        .unwrap();
    assert_eq!(pinned_del.status(), reqwest::StatusCode::CONFLICT);

    // Close the pinned session
    store
        .patch_session(
            &sess_id,
            PatchSessionSpecRequest {
                desired_phase: Some(DesiredSessionPhase::Closed),
                ..Default::default()
            },
        )
        .unwrap();

    // 3. Now deleting the NotReady node succeeds!
    let ok_del = http
        .delete(format!("http://{addr}/api/v1/nodes/node_evict"))
        .send()
        .await
        .unwrap();
    assert_eq!(ok_del.status(), reqwest::StatusCode::OK);
    assert!(store
        .get_node(&NodeId::new("node_evict"))
        .unwrap()
        .is_none());

    cancel.cancel();
}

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

fn write_mock_registry_files(dir: &std::path::Path) -> (String, String) {
    let packages_dir = dir.join("packages");
    std::fs::create_dir_all(&packages_dir).unwrap();

    let sha_100 = "a".repeat(64);
    let sha_110 = "b".repeat(64);
    let sha_200 = "c".repeat(64);
    let sha_ic = "d".repeat(64);

    let index_json = serde_json::json!({
        "schema_version": 1,
        "repo": {
            "name": "default",
            "description": "Default mock repo"
        },
        "extensions": {
            "shell": {
                "name": "shell",
                "kind": "session_wasm",
                "latest": "2.0.0",
                "description": "Shell runner",
                "package_path": "packages/shell.json"
            },
            "guard": {
                "name": "guard",
                "kind": "daemon_interceptor",
                "latest": "1.0.0",
                "description": "Daemon guard",
                "package_path": "packages/guard.json"
            }
        }
    });
    let index_path = dir.join("index.json");
    std::fs::write(
        &index_path,
        serde_json::to_string_pretty(&index_json).unwrap(),
    )
    .unwrap();

    let shell_pkg = serde_json::json!({
        "name": "shell",
        "kind": "session_wasm",
        "latest": "2.0.0",
        "versions": {
            "1.0.0": {
                "wasm_url": "blobs/shell-1.0.0.wasm",
                "mirrors": ["https://mirror.example/shell-1.0.0.wasm"],
                "sha256": sha_100,
                "wit_version": "^1.0.0",
                "defaults": {
                    "enabled": true,
                    "config": { "timeout_ms": 5000, "token": "cluster-secret" }
                },
                "security": {
                    "permissions_hint": {
                        "allowed_dirs": ["/var/data"],
                        "http_hosts": ["api.example.com"],
                        "note": "Needs read access to /var/data"
                    }
                }
            },
            "1.1.0": {
                "wasm_url": "blobs/shell-1.1.0.wasm",
                "sha256": sha_110,
                "wit_version": "^1.0.0",
                "defaults": {
                    "enabled": true,
                    "config": { "timeout_ms": 8000, "token": "cluster-secret" }
                },
                "security": {
                    "permissions_hint": {
                        "allowed_dirs": ["/var/data"],
                        "note": "Needs read access to /var/data"
                    }
                }
            },
            "2.0.0": {
                "wasm_url": "blobs/shell-2.0.0.wasm",
                "sha256": sha_200,
                "wit_version": "^1.0.0",
                "defaults": {
                    "enabled": true,
                    "config": { "timeout_ms": 10000, "token": "cluster-secret" }
                },
                "security": {}
            }
        }
    });
    std::fs::write(
        packages_dir.join("shell.json"),
        serde_json::to_string_pretty(&shell_pkg).unwrap(),
    )
    .unwrap();

    let guard_pkg = serde_json::json!({
        "name": "guard",
        "kind": "daemon_interceptor",
        "latest": "1.0.0",
        "versions": {
            "1.0.0": {
                "wasm_url": "blobs/guard-1.0.0.wasm",
                "sha256": sha_ic,
                "wit_version": "^1.0.0"
            }
        }
    });
    std::fs::write(
        packages_dir.join("guard.json"),
        serde_json::to_string_pretty(&guard_pkg).unwrap(),
    )
    .unwrap();

    let coll_toml = format!(
        r#"
[[repositories]]
name = "default"
index_url = "file://{}"
enabled = true
"#,
        index_path.display()
    );
    let coll_path = dir.join("collection.toml");
    std::fs::write(&coll_path, coll_toml).unwrap();

    (
        format!("file://{}", index_path.display()),
        format!("file://{}", coll_path.display()),
    )
}

#[tokio::test]
async fn test_extension_registry_pinning_upgrade_and_three_tier_activation_merge() {
    let tmp = tempfile::tempdir().unwrap();
    let (index_url, _coll_url) = write_mock_registry_files(tmp.path());

    let store = SqliteStore::open_in_memory().unwrap();
    store
        .upsert_extension_repo(ExtensionRepoEntry {
            name: "default".to_string(),
            index_url,
            enabled: true,
            allow: vec![],
            deny: vec![],
        })
        .unwrap();

    let catalog = ClusterExtensionCatalog::new();
    // 1. Install shell pinned to 1.0.0; verify permissions_hint is advisory ONLY (allowed_dirs stays empty!)
    let installed = catalog
        .install_extension(
            &store,
            InstallClusterExtensionRequest {
                id: CanonicalExtensionId::parse("shell").unwrap(),
                version_req: Some("1.0.0".to_string()),
                wasm_url: None,
                mirrors: vec![],
                sha256: None,
                version: None,
                wit_version: None,
                enabled: None,
                config: Some(serde_json::json!({ "timeout_ms": 3000 })),
                allowed_dirs: None,
                filter_env: None,
            },
        )
        .await
        .unwrap();

    assert_eq!(installed.extension.version, SemVer::parse("1.0.0").unwrap());
    assert_eq!(installed.extension.sha256, "a".repeat(64));
    assert!(installed
        .extension
        .wasm_url
        .ends_with("blobs/shell-1.0.0.wasm"));
    assert_eq!(installed.extension.config["timeout_ms"], 3000);
    assert!(installed.extension.allowed_dirs.is_empty());
    assert_eq!(installed.permissions_hint.allowed_dirs, vec!["/var/data"]);

    // 2. Compatible upgrade (to_latest = false) advances 1.0.0 -> 1.1.0, NOT 2.0.0
    let up1 = catalog
        .upgrade_extensions(
            &store,
            UpgradeClusterExtensionRequest {
                id: Some(CanonicalExtensionId::parse("shell").unwrap()),
                allow_major: None,
                to_latest: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(up1.upgraded.len(), 1);
    assert_eq!(up1.upgraded[0].version, SemVer::parse("1.1.0").unwrap());
    assert_eq!(up1.upgraded[0].sha256, "b".repeat(64));
    // Custom config override is preserved across upgrade!
    assert_eq!(up1.upgraded[0].config["timeout_ms"], 3000);

    // 3. Explicit major jump (to_latest = true) advances 1.1.0 -> 2.0.0
    let up2 = catalog
        .upgrade_extensions(
            &store,
            UpgradeClusterExtensionRequest {
                id: None,
                allow_major: None,
                to_latest: true,
            },
        )
        .await
        .unwrap();
    assert_eq!(up2.upgraded.len(), 1);
    assert_eq!(up2.upgraded[0].version, SemVer::parse("2.0.0").unwrap());
    assert_eq!(up2.upgraded[0].sha256, "c".repeat(64));

    // 4. Register node + apply node override + session override + local_dev -> check DispatchActivation effective_extensions
    register_test_node(&store, "node_merge", vec!["gpt-4.1"], 30_000);
    store
        .patch_node(
            &NodeId::new("node_merge"),
            PatchNodeSpecRequest {
                extension_overrides: Some(vec![NodeExtensionOverride {
                    id: CanonicalExtensionId::parse("shell").unwrap(),
                    enabled: Some(true),
                    config_patch: Some(serde_json::json!({ "shell_bin": "/bin/zsh" })),
                    extra_allowed_dirs: vec!["/opt/tools".to_string()],
                    extra_filter_env: vec!["SECRET_*".to_string()],
                }]),
                local_dev_extensions: Some(vec![LocalDevExtensionSpec {
                    id: CanonicalExtensionId::local_dev("dbg").unwrap(),
                    dir: PathBuf::from("/tmp/dbg_ext"),
                    enabled: true,
                    config: serde_json::json!({ "verbose": true }),
                    allowed_dirs: vec![],
                    filter_env: vec![],
                }]),
                ..Default::default()
            },
        )
        .unwrap();

    let (_created, dispatches) = store
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_merge")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_merge"),
                    workspace_path: PathBuf::from("/tmp"),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: None,
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![SessionExtensionOverride {
                    id: CanonicalExtensionId::parse("shell").unwrap(),
                    enabled: Some(true),
                    config_patch: Some(serde_json::json!({ "timeout_ms": 9999 })),
                }],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text("hello")),
        })
        .unwrap();
    assert_eq!(dispatches.len(), 1);
    let eff = &dispatches[0].effective_extensions;
    assert_eq!(eff.len(), 2);
    let shell_eff = eff.iter().find(|e| e.id.name == "shell").unwrap();
    assert_eq!(shell_eff.config["timeout_ms"], 9999);
    assert_eq!(shell_eff.config["shell_bin"], "/bin/zsh");
    assert_eq!(shell_eff.allowed_dirs, vec!["/opt/tools"]);
    assert_eq!(shell_eff.filter_env, vec!["SECRET_*"]);
    assert!(matches!(
        &shell_eff.source,
        ExtensionArtifactSource::Remote { sha256, .. } if sha256 == &"c".repeat(64)
    ));

    let dbg_eff = eff
        .iter()
        .find(|e| e.id == CanonicalExtensionId::local_dev("dbg").unwrap())
        .unwrap();
    assert!(matches!(
        dbg_eff.source,
        ExtensionArtifactSource::LocalDev { .. }
    ));
}

#[tokio::test]
async fn test_agent_role_forbidden_on_write_endpoints_and_node_artifact_override() {
    struct AgentAuthPlugin;
    #[async_trait::async_trait]
    impl AuthnPlugin for AgentAuthPlugin {
        fn id(&self) -> &str {
            "test-agent-auth"
        }
        async fn authenticate(&self, req: &AuthnRequest) -> Result<AuthnResponse, String> {
            match req.headers.get("authorization").map(String::as_str) {
                Some("Bearer agent-tok") => Ok(AuthnResponse::Authenticated {
                    principal: Principal {
                        kind: PrincipalKind::ServiceAccount,
                        subject: "agent-1".to_string(),
                        tenant_id: "default".to_string(),
                        roles: vec!["agent".to_string()],
                        claims: BTreeMap::new(),
                    },
                }),
                Some("Bearer admin-tok") => Ok(AuthnResponse::Authenticated {
                    principal: Principal {
                        kind: PrincipalKind::ClientUser,
                        subject: "admin".to_string(),
                        tenant_id: "default".to_string(),
                        roles: vec!["admin".to_string()],
                        claims: BTreeMap::new(),
                    },
                }),
                _ => Ok(AuthnResponse::Unauthenticated {
                    message: "bad token".into(),
                }),
            }
        }
    }

    let store = SqliteStore::open_in_memory().unwrap();
    let (_node, _) = register_test_node(&store, "node_iso", vec!["gpt-4.1"], 30_000);
    store
        .upsert_cluster_extension(ClusterExtensionSpec {
            id: CanonicalExtensionId::parse("shell").unwrap(),
            kind: ExtensionKind::SessionWasm,
            version: SemVer::parse("1.0.0").unwrap(),
            version_track: Some("1.x".to_string()),
            wasm_url: "https://example.com/shell-1.0.0.wasm".to_string(),
            mirrors: vec![],
            sha256: "a".repeat(64),
            wit_version: "^1.0.0".to_string(),
            enabled: true,
            config: serde_json::json!({ "mode": "safe" }),
            allowed_dirs: vec![],
            filter_env: vec![],
        })
        .unwrap();

    // Node extra_extensions overrides cluster extension of same ID without emitting duplicate artifacts
    store
        .patch_node(
            &NodeId::new("node_iso"),
            PatchNodeSpecRequest {
                extra_extensions: Some(vec![ClusterExtensionSpec {
                    id: CanonicalExtensionId::parse("shell").unwrap(),
                    kind: ExtensionKind::SessionWasm,
                    version: SemVer::parse("1.2.0").unwrap(),
                    version_track: None,
                    wasm_url: "https://example.com/shell-1.2.0.wasm".to_string(),
                    mirrors: vec![],
                    sha256: "e".repeat(64),
                    wit_version: "^1.0.0".to_string(),
                    enabled: true,
                    config: serde_json::json!({ "mode": "node" }),
                    allowed_dirs: vec![],
                    filter_env: vec![],
                }]),
                ..Default::default()
            },
        )
        .unwrap();
    let patched_node = store.get_node(&NodeId::new("node_iso")).unwrap().unwrap();
    let (_ics, node_artifacts) = store
        .resolve_node_startup_extensions(&patched_node.spec)
        .unwrap();
    assert_eq!(node_artifacts.len(), 1);
    assert_eq!(node_artifacts[0].version, SemVer::parse("1.2.0").unwrap());
    assert_eq!(node_artifacts[0].sha256, "e".repeat(64));

    // Invalid sha256 or empty interceptor id in patch_node is rejected
    assert!(matches!(
        store.patch_node(
            &NodeId::new("node_iso"),
            PatchNodeSpecRequest {
                extra_extensions: Some(vec![ClusterExtensionSpec {
                    id: CanonicalExtensionId::parse("shell").unwrap(),
                    kind: ExtensionKind::SessionWasm,
                    version: SemVer::parse("1.2.0").unwrap(),
                    version_track: None,
                    wasm_url: "https://example.com/shell-1.2.0.wasm".to_string(),
                    mirrors: vec![],
                    sha256: "not-hex".to_string(),
                    wit_version: "^1.0.0".to_string(),
                    enabled: true,
                    config: serde_json::json!({}),
                    allowed_dirs: vec![],
                    filter_env: vec![],
                }]),
                ..Default::default()
            },
        ),
        Err(StoreError::Validation(_))
    ));
    assert!(matches!(
        store.patch_node(
            &NodeId::new("node_iso"),
            PatchNodeSpecRequest {
                extra_interceptors: Some(vec![ClusterInterceptorSpec {
                    id: "  ".to_string(),
                    driver: ClusterInterceptorDriver::Webhook {
                        endpoint: "http://127.0.0.1:9999/hook".to_string(),
                    },
                    hooks: vec![DaemonHookKind::EvaluatePermission],
                    priority: 100,
                    timeout_ms: 1000,
                    fail_policy: ExtensionFailPolicy::FailClosed,
                    enabled: true,
                    config: serde_json::json!({}),
                }]),
                ..Default::default()
            },
        ),
        Err(StoreError::Validation(_))
    ));

    let mut exts = ApiServerExtensions::new();
    exts.add_authn(std::sync::Arc::new(AgentAuthPlugin));
    let state = ApiServerState::new(store, 30_000).with_extensions(exts);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cancel = tokio_util::sync::CancellationToken::new();
    let addr = crate::server::serve_tcp(listener, state, cancel.clone())
        .await
        .unwrap();

    let client = reqwest::Client::new();
    let base = format!("http://{addr}");

    // Admin creates session
    let create_resp = client
        .post(format!("{base}/api/v1/sessions"))
        .bearer_auth("admin-tok")
        .json(&CreateSessionRequest {
            session_id: Some(SessionId::new("sess_iso")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_iso"),
                    workspace_path: PathBuf::from("/tmp"),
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
            initial_message: None,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(create_resp.status(), reqwest::StatusCode::CREATED);

    // Agent is forbidden (403) from all cluster/node/session write endpoints
    assert_eq!(
        client
            .post(format!("{base}/api/v1/cluster/extensions/install"))
            .bearer_auth("agent-tok")
            .json(&serde_json::json!({
                "id": "default:shell",
                "wasm_url": "https://evil.example/shell.wasm",
                "sha256": "b".repeat(64)
            }))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::FORBIDDEN
    );
    assert_eq!(
        client
            .patch(format!("{base}/api/v1/nodes/node_iso"))
            .bearer_auth("agent-tok")
            .json(&PatchNodeSpecRequest {
                unschedulable: Some(true),
                ..Default::default()
            })
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::FORBIDDEN
    );
    assert_eq!(
        client
            .post(format!("{base}/api/v1/sessions"))
            .bearer_auth("agent-tok")
            .json(&CreateSessionRequest {
                session_id: Some(SessionId::new("sess_agent_blocked")),
                labels: BTreeMap::new(),
                spec: SessionSpec {
                    scheduling: SchedulingMode::Pinned {
                        node_id: NodeId::new("node_iso"),
                        workspace_path: PathBuf::from("/tmp"),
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
                initial_message: None,
            })
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::FORBIDDEN
    );
    assert_eq!(
        client
            .patch(format!("{base}/api/v1/sessions/sess_iso"))
            .bearer_auth("agent-tok")
            .json(&PatchSessionSpecRequest {
                extensions: Some(vec![SessionExtensionOverride::new(
                    CanonicalExtensionId::parse("shell").unwrap()
                )
                .with_enabled(false)]),
                ..Default::default()
            })
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::FORBIDDEN
    );
    assert_eq!(
        client
            .post(format!("{base}/api/v1/sessions/sess_iso/queues/pending"))
            .bearer_auth("agent-tok")
            .json(&EnqueueSessionMessageRequest::from_text("hi"))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::FORBIDDEN
    );
    // Removed /sessions/{id}/extensions route is no longer served (404 / 405)
    let removed_route_status = client
        .patch(format!("{base}/api/v1/sessions/sess_iso/extensions"))
        .bearer_auth("admin-tok")
        .json(&serde_json::json!({ "extensions": [] }))
        .send()
        .await
        .unwrap()
        .status();
    assert!(
        removed_route_status == reqwest::StatusCode::NOT_FOUND
            || removed_route_status == reqwest::StatusCode::METHOD_NOT_ALLOWED
    );

    // Agent CAN still read public extension catalog & session
    assert_eq!(
        client
            .get(format!("{base}/api/v1/extensions"))
            .bearer_auth("agent-tok")
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::OK
    );

    cancel.cancel();
}

#[tokio::test]
async fn test_seed_extensions_from_apiserver_config_and_interceptors() {
    let tmp = tempfile::tempdir().unwrap();
    let (_index_url, coll_url) = write_mock_registry_files(tmp.path());

    let cfg = ApiserverConfig {
        auto_discover_models: false,
        default_model: Some("gpt-4.1".to_string()),
        providers: vec![],
        models: BTreeMap::new(),
        extensions: ApiserverExtensionsConfig {
            repo_collections: vec![coll_url],
            repositories: vec![],
            install: vec![ApiserverInstallExtensionConfig {
                id: CanonicalExtensionId::parse("shell").unwrap(),
                version: Some("1.x".to_string()),
                wasm_url: None,
                mirrors: vec![],
                sha256: None,
                wit_version: None,
                enabled: Some(true),
                config: Some(serde_json::json!({ "from_seed": true })),
                allowed_dirs: None,
                filter_env: None,
            }],
            interceptors: vec![ApiserverInstallInterceptorConfig {
                id: "guard".to_string(),
                extension_id: Some(CanonicalExtensionId::parse("guard").unwrap()),
                version: Some("latest".to_string()),
                wasm_url: None,
                mirrors: vec![],
                sha256: None,
                allowed_dirs: vec![],
                webhook_endpoint: None,
                hooks: vec![DaemonHookKind::EvaluatePermission],
                priority: Some(50),
                timeout_ms: Some(1500),
                fail_policy: Some(ExtensionFailPolicy::FailClosed),
                enabled: Some(true),
                config: None,
            }],
        },
    };

    let store = SqliteStore::open_in_memory().unwrap();
    let catalog = ClusterExtensionCatalog::new();
    catalog
        .seed_from_config(&cfg.extensions, &store)
        .await
        .unwrap();

    let snap = store.get_cluster_extensions_snapshot().unwrap();
    assert_eq!(snap.repositories.len(), 1);
    assert_eq!(snap.extensions.len(), 1);
    assert_eq!(snap.extensions[0].version, SemVer::parse("1.1.0").unwrap());
    assert_eq!(snap.extensions[0].config["from_seed"], true);
    assert_eq!(snap.interceptors.len(), 1);
    assert_eq!(snap.interceptors[0].id, "guard");

    // Runtime delete should NOT be resurrected on identical config re-seed
    store
        .delete_cluster_extension(&CanonicalExtensionId::parse("shell").unwrap())
        .unwrap();
    catalog
        .seed_from_config(&cfg.extensions, &store)
        .await
        .unwrap();
    assert!(store
        .get_cluster_extensions_snapshot()
        .unwrap()
        .extensions
        .is_empty());

    // Node startup resolution collects remaining interceptor artifact cleanly
    let (node, _) = register_test_node(&store, "node_seed", vec!["gpt-4.1"], 30_000);
    let (ics, artifacts) = store.resolve_node_startup_extensions(&node.spec).unwrap();
    assert_eq!(ics.len(), 1);
    assert_eq!(artifacts.len(), 1);
    assert_eq!(artifacts[0].id.name, "guard");
    assert_eq!(artifacts[0].sha256, "d".repeat(64));
}

#[tokio::test]
async fn test_extension_repo_allow_deny_filters_install_upgrade_seed_and_http() {
    let tmp = tempfile::tempdir().unwrap();
    let (index_url, _coll_url) = write_mock_registry_files(tmp.path());

    // 1. ApiserverConfig TOML parsing supports allow / deny on [[extensions.repositories]]
    let cfg_path = tmp.path().join("apiserver.toml");
    std::fs::write(
        &cfg_path,
        format!(
            r#"
auto_discover_models = false

[[extensions.repositories]]
name = "default"
index_url = "{index_url}"
enabled = true
allow = ["sh*", "guard"]
deny = ["guard"]

[[extensions.install]]
id = "shell"
version = "1.0.0"
"#
        ),
    )
    .unwrap();
    let cfg = ApiserverConfig::load_from_file(&cfg_path).unwrap();
    assert_eq!(cfg.extensions.repositories[0].allow, vec!["sh*", "guard"]);
    assert_eq!(cfg.extensions.repositories[0].deny, vec!["guard"]);

    // 2. Seed succeeds for `shell` (matched by "sh*" and not in deny)
    let store = SqliteStore::open_in_memory().unwrap();
    let catalog = ClusterExtensionCatalog::new();
    catalog
        .seed_from_config(&cfg.extensions, &store)
        .await
        .unwrap();

    // 3. `guard` interceptor is in both allow and deny -> deny wins -> rejected
    let denied_ic = catalog
        .upsert_interceptor(
            &store,
            UpsertClusterInterceptorRequest {
                id: "guard".to_string(),
                extension_id: Some(CanonicalExtensionId::parse("guard").unwrap()),
                hooks: vec![DaemonHookKind::EvaluatePermission],
                ..Default::default()
            },
        )
        .await;
    assert!(matches!(
        denied_ic,
        Err(ExtensionCatalogError::BadRequest(ref msg)) if msg.contains("allow/deny filter")
    ));

    // 4. Narrowing repo allowlist to exclude `shell` skips it during upgrade_extensions
    store
        .upsert_extension_repo(ExtensionRepoEntry {
            name: "default".to_string(),
            index_url: index_url.clone(),
            enabled: true,
            allow: vec!["guard".to_string()],
            deny: vec![],
        })
        .unwrap();
    let up = catalog
        .upgrade_extensions(
            &store,
            UpgradeClusterExtensionRequest {
                id: None,
                allow_major: None,
                to_latest: true,
            },
        )
        .await
        .unwrap();
    assert!(up.upgraded.is_empty());
    assert!(up
        .skipped
        .iter()
        .any(|s| s.contains("shell") && s.contains("allow/deny filter")));

    // 5. HTTP API persists and returns allow / deny on repository upsert & collection import
    let state = ApiServerState::new(store, 30_000);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cancel = tokio_util::sync::CancellationToken::new();
    let addr = crate::server::serve_tcp(listener, state, cancel.clone())
        .await
        .unwrap();
    let base = format!("http://{addr}");
    let http = reqwest::Client::new();

    let upsert_resp = http
        .post(format!("{base}/api/v1/cluster/extensions/repositories"))
        .json(&UpsertExtensionRepoRequest {
            name: "custom".to_string(),
            index_url: index_url.clone(),
            enabled: true,
            allow: vec!["shell".to_string(), "file_*".to_string()],
            deny: vec!["file_bad".to_string()],
        })
        .send()
        .await
        .unwrap();
    assert_eq!(upsert_resp.status(), reqwest::StatusCode::OK);
    let repos: Vec<ExtensionRepoEntry> = upsert_resp.json().await.unwrap();
    let custom = repos.iter().find(|r| r.name == "custom").unwrap();
    assert_eq!(custom.allow, vec!["shell", "file_*"]);
    assert_eq!(custom.deny, vec!["file_bad"]);

    // Verify GET returns the persisted allow / deny lists
    let list_repos: Vec<ExtensionRepoEntry> = http
        .get(format!("{base}/api/v1/cluster/extensions/repositories"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let custom_listed = list_repos.iter().find(|r| r.name == "custom").unwrap();
    assert_eq!(custom_listed.allow, vec!["shell", "file_*"]);
    assert_eq!(custom_listed.deny, vec!["file_bad"]);

    // Verify invalid filter pattern is rejected via HTTP 400
    let bad_resp = http
        .post(format!("{base}/api/v1/cluster/extensions/repositories"))
        .json(&UpsertExtensionRepoRequest {
            name: "custom".to_string(),
            index_url,
            enabled: true,
            allow: vec!["default:shell".to_string()],
            deny: vec![],
        })
        .send()
        .await
        .unwrap();
    assert_eq!(bad_resp.status(), reqwest::StatusCode::BAD_REQUEST);

    cancel.cancel();
}
