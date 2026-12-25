use super::*;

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
        system_prompt: None,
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
            metadata: CreateMetadata::default(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_evict"),
                    workspace_path: PathBuf::from("/tmp/ws_evict"),
                },
                sources: vec![],
                producer: None,
            },
            mut_spec: SessionMutSpec {
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                ..Default::default()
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
            PatchSessionRequest {
                mut_spec: Some(SessionMutSpecPatch {
                    desired_phase: Some(DesiredSessionPhase::Closed),
                    ..Default::default()
                }),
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
fn test_node_four_segment_restart_syncs_spec_and_preserves_mut_spec_and_metadata() {
    let store = SqliteStore::open_in_memory().unwrap();
    let nid = NodeId::new("node_layers");
    let spec_v1 = NodeSpec {
        labels: BTreeMap::from([("tier".into(), "base".into())]),
        node_prompt: Some("prompt v1".into()),
        local_models: vec!["gpt-4.1".into()],
        max_concurrent_runners: 4,
        max_turns: Some(12),
        max_tool_calls_per_turn: 10,
        allowed_workspace_dirs: vec!["/tmp".into()],
        ..Default::default()
    };
    store
        .register_node_with_spec(
            nid.clone(),
            "host".into(),
            "linux".into(),
            "x86_64".into(),
            spec_v1,
            vec![],
            30_000,
            None,
        )
        .unwrap();

    // Admin patches metadata.labels, metadata.annotations, and mut_spec hot overrides
    let patched = store
        .patch_node(
            &nid,
            PatchNodeRequest {
                metadata: Some(MetadataPatch {
                    labels: Some(BTreeMap::from([("tier".into(), "canary".into())])),
                    annotations: Some(BTreeMap::from([("owner".into(), "admin".into())])),
                }),
                mut_spec: Some(NodeMutSpecPatch {
                    max_concurrent_runners: Some(Some(8)),
                    max_turns: Some(Some(30)),
                    node_prompt_override: Some(Some("hot override".into())),
                    ..Default::default()
                }),
            },
        )
        .unwrap();
    assert_eq!(patched.status.effective_labels["tier"], "canary");
    assert_eq!(patched.metadata.annotations["owner"], "admin");
    assert_eq!(patched.status.max_concurrent_runners, 8);
    assert_eq!(patched.status.max_turns, Some(30));
    assert_eq!(patched.status.effective_node_prompt, "hot override");

    // Daemon restarts with updated local daemon.toml: updates `spec`, preserves `metadata` & `mut_spec`
    let spec_v2 = NodeSpec {
        labels: BTreeMap::from([
            ("tier".into(), "base-v2".into()),
            ("gpu".into(), "rocm".into()),
        ]),
        node_prompt: Some("prompt v2".into()),
        local_models: vec!["gpt-4.1".into()],
        max_concurrent_runners: 6,
        max_turns: Some(15),
        max_tool_calls_per_turn: 25,
        allowed_workspace_dirs: vec!["/tmp".into(), "/work".into()],
        ..Default::default()
    };
    let (restarted, _) = store
        .register_node_with_spec(
            nid.clone(),
            "host".into(),
            "linux".into(),
            "x86_64".into(),
            spec_v2,
            vec![],
            30_000,
            None,
        )
        .unwrap();
    assert_eq!(restarted.spec.max_tool_calls_per_turn, 25);
    assert_eq!(restarted.status.max_tool_calls_per_turn, 25);
    assert_eq!(restarted.status.effective_labels["tier"], "canary");
    assert_eq!(restarted.status.effective_labels["gpu"], "rocm");
    assert_eq!(restarted.metadata.annotations["owner"], "admin");
    assert_eq!(restarted.status.max_concurrent_runners, 8);
    assert_eq!(restarted.status.max_turns, Some(30));
    assert_eq!(restarted.status.effective_node_prompt, "hot override");

    // Clear mut_spec overrides with null -> falls back to refreshed spec v2 values
    let cleared = store
        .patch_node(
            &nid,
            PatchNodeRequest {
                metadata: None,
                mut_spec: Some(NodeMutSpecPatch {
                    max_concurrent_runners: Some(None),
                    max_turns: Some(None),
                    node_prompt_override: Some(None),
                    ..Default::default()
                }),
            },
        )
        .unwrap();
    assert_eq!(cleared.status.max_concurrent_runners, 6);
    assert_eq!(cleared.status.max_turns, Some(15));
    assert_eq!(cleared.status.effective_node_prompt, "prompt v2");
}
