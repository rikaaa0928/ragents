use super::*;
use axum::{routing::get, Json, Router};
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

struct ClusterTestAuthPlugin;
#[async_trait::async_trait]
impl AuthnPlugin for ClusterTestAuthPlugin {
    fn id(&self) -> &str {
        "cluster-test-auth"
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
                message: "unauthorized".to_string(),
            }),
        }
    }
}

#[tokio::test]
async fn test_cluster_four_segment_restart_seed_override_reset_and_agent_rbac() {
    let mock_router = Router::new().route(
        "/v1/models",
        get(|| async {
            Json(serde_json::json!({
                "data": [
                    { "id": "disc-model-a", "owned_by": "mock" },
                    { "id": "disc-model-b", "owned_by": "mock" }
                ]
            }))
        }),
    );
    let mock_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = mock_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(mock_listener, mock_router).await;
    });

    let db_dir = tempfile::tempdir().unwrap();
    let db_path = db_dir.path().join("cluster.sqlite3");

    let mut cfg1_models = BTreeMap::new();
    cfg1_models.insert(
        "pinned-model".to_string(),
        ApiserverModelConfig {
            base_url: format!("http://{mock_addr}"),
            api_key: Some("sk-secret-pinned".to_string()),
            api_key_env: None,
            extra_headers: BTreeMap::new(),
            default_temperature: Some(0.25),
            default_max_output_tokens: Some(2048),
        },
    );
    let cfg1 = ApiserverConfig {
        system_prompt: Some("Boot cluster prompt v1".to_string()),
        auto_discover_models: true,
        default_model: Some("pinned-model".to_string()),
        providers: vec![ApiserverProviderConfig {
            name: Some("rosetta".to_string()),
            base_url: format!("http://{mock_addr}"),
            api_key: Some("sk-rosetta-secret".to_string()),
            api_key_env: None,
            extra_headers: BTreeMap::from([("x-provider-tok".to_string(), "sec".to_string())]),
            default_temperature: Some(0.1),
            default_max_output_tokens: Some(4096),
        }],
        models: cfg1_models,
        extensions: Default::default(),
    };

    let store1 = SqliteStore::open(&db_path).unwrap();
    let catalog1 = Arc::new(ClusterModelCatalog::from_config(cfg1.clone()));
    catalog1.refresh(Some(&store1)).await.unwrap();
    let state1 = ApiServerState::new_with_catalog(store1.clone(), 5_000, catalog1.clone());

    let (node, _) = store1
        .register_node_with_models_and_running_activations(
            NodeId::new("node_c1"),
            "h1".to_string(),
            "linux".to_string(),
            "x86_64".to_string(),
            BTreeMap::new(),
            vec![],
            true,
            None,
            None,
            PermissionPolicyLayer::default(),
            vec![],
            vec![],
            4,
            5_000,
            None,
        )
        .unwrap();
    assert_eq!(node.status.default_model.as_deref(), Some("pinned-model"));

    // Create an idle open session; create_session seeds latest_prompt_parts from cluster prompt
    let (created, _) = store1
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_idle_prompt")),
            metadata: CreateMetadata::default(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_c1"),
                    workspace_path: db_dir.path().to_path_buf(),
                },
                sources: vec![],
                producer: None,
            },
            mut_spec: SessionMutSpec::default(),
            initial_message: None,
        })
        .unwrap();
    assert_eq!(
        created
            .session
            .status
            .latest_prompt_parts
            .as_ref()
            .unwrap()
            .system_prompt,
        "Boot cluster prompt v1"
    );

    let mut auth_exts = ApiServerExtensions::new();
    auth_exts.add_authn(Arc::new(ClusterTestAuthPlugin));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cancel = CancellationToken::new();
    let addr = serve_tcp(listener, state1.with_extensions(auth_exts), cancel.clone())
        .await
        .unwrap();
    let base = format!("http://{addr}");
    let http = reqwest::Client::new();

    // Verify GET hides secrets (`has_api_key: true`, no secret strings)
    let fetched: Cluster = http
        .get(format!("{base}/api/v1/cluster"))
        .bearer_auth("agent-tok")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let fetched_json = serde_json::to_string(&fetched).unwrap();
    assert!(!fetched_json.contains("sk-rosetta-secret"));
    assert!(!fetched_json.contains("sk-secret-pinned"));
    assert!(!fetched_json.contains("x-provider-tok"));
    assert_eq!(fetched.metadata.id, CLUSTER_RESOURCE_ID);
    assert_eq!(
        fetched.status.effective_system_prompt,
        "Boot cluster prompt v1"
    );
    assert!(fetched.status.effective_models.contains_key("disc-model-a"));
    assert!(fetched.status.effective_models.contains_key("disc-model-b"));

    // Agent cannot PATCH /api/v1/cluster -> 403
    let forbidden_resp = http
        .patch(format!("{base}/api/v1/cluster"))
        .bearer_auth("agent-tok")
        .json(&PatchClusterRequest {
            mut_spec: Some(ClusterMutSpecPatch {
                system_prompt: Some(Some("hijack".to_string())),
                ..Default::default()
            }),
            ..Default::default()
        })
        .send()
        .await
        .unwrap();
    assert_eq!(forbidden_resp.status(), reqwest::StatusCode::FORBIDDEN);

    // Admin patches: custom system_prompt, disables disc-model-b, adds custom-alias referencing provider "rosetta", changes default_model, edits labels
    let mut mut_models = BTreeMap::new();
    mut_models.insert(
        "disc-model-b".to_string(),
        ClusterModelMutSpec {
            enabled: Some(false),
            ..Default::default()
        },
    );
    mut_models.insert(
        "custom-alias".to_string(),
        ClusterModelMutSpec {
            provider: Some("rosetta".to_string()),
            default_temperature: Some(0.7),
            ..Default::default()
        },
    );
    let patched: Cluster = http
        .patch(format!("{base}/api/v1/cluster"))
        .bearer_auth("admin-tok")
        .json(&PatchClusterRequest {
            metadata: Some(MetadataPatch {
                labels: Some(BTreeMap::from([("env".to_string(), "staging".to_string())])),
                annotations: None,
            }),
            mut_spec: Some(ClusterMutSpecPatch {
                system_prompt: Some(Some("Hot cluster prompt".to_string())),
                default_model: Some(Some("custom-alias".to_string())),
                models: Some(Some(mut_models)),
                ..Default::default()
            }),
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    assert_eq!(patched.status.effective_system_prompt, "Hot cluster prompt");
    assert_eq!(
        patched.status.effective_default_model.as_deref(),
        Some("custom-alias")
    );
    assert!(patched.status.effective_models.contains_key("custom-alias"));
    assert!(!patched
        .status
        .active_model_ids()
        .contains(&"disc-model-b".to_string()));
    assert_eq!(
        patched.metadata.labels.get("env").map(String::as_str),
        Some("staging")
    );

    // Idle open session's latest_prompt_parts.system_prompt updated in place!
    let sess = store1
        .get_session(&SessionId::new("sess_idle_prompt"))
        .unwrap()
        .unwrap();
    assert_eq!(
        sess.status.latest_prompt_parts.unwrap().system_prompt,
        "Hot cluster prompt"
    );

    // Node's status.default_model and supported_models refreshed immediately!
    let n1 = store1.get_node(&NodeId::new("node_c1")).unwrap().unwrap();
    assert_eq!(n1.status.default_model.as_deref(), Some("custom-alias"));
    assert!(n1
        .status
        .supported_models
        .contains(&"custom-alias".to_string()));
    assert!(!n1
        .status
        .supported_models
        .contains(&"disc-model-b".to_string()));

    // Disabling auto_discover_models clears discovered models from status
    let no_disc: Cluster = http
        .patch(format!("{base}/api/v1/cluster"))
        .bearer_auth("admin-tok")
        .json(&PatchClusterRequest {
            mut_spec: Some(ClusterMutSpecPatch {
                auto_discover_models: Some(Some(false)),
                ..Default::default()
            }),
            ..Default::default()
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!no_disc.status.effective_auto_discover_models);
    assert!(no_disc.status.discovered_models.is_empty());
    assert!(!no_disc
        .status
        .active_model_ids()
        .contains(&"disc-model-a".to_string()));

    // Verify secret inheritance from `rosetta` provider for `custom-alias` in ClusterModelCatalog
    let resolved = catalog1
        .resolve_provider_for_store(Some(&store1), Some("custom-alias"))
        .expect("custom-alias resolves through provider rosetta");
    assert_eq!(resolved.api_key, "sk-rosetta-secret");
    assert_eq!(
        resolved
            .extra_headers
            .get("x-provider-tok")
            .map(String::as_str),
        Some("sec")
    );
    assert_eq!(resolved.default_temperature, Some(0.7));

    // Restart simulation with updated apiserver.toml `spec` (v2 prompt + new default_model), while `mut_spec` MUST survive!
    cancel.cancel();
    drop(store1);
    let mut cfg2 = cfg1.clone();
    cfg2.system_prompt = Some("Boot cluster prompt v2".to_string());
    cfg2.default_model = Some("pinned-model".to_string());
    let store2 = SqliteStore::open(&db_path).unwrap();
    let catalog2 = Arc::new(ClusterModelCatalog::from_config(cfg2));
    catalog2.refresh(Some(&store2)).await.unwrap();

    let after_restart = store2.get_cluster().unwrap();
    assert_eq!(after_restart.spec.system_prompt, "Boot cluster prompt v2");
    assert_eq!(
        after_restart.mut_spec.system_prompt.as_deref(),
        Some("Hot cluster prompt")
    );
    assert_eq!(
        after_restart.status.effective_system_prompt,
        "Hot cluster prompt"
    );
    assert_eq!(
        after_restart.status.effective_default_model.as_deref(),
        Some("custom-alias")
    );
    assert!(!after_restart.status.effective_auto_discover_models);
    assert_eq!(
        after_restart.metadata.labels.get("env").map(String::as_str),
        Some("staging")
    );

    // Resetting `mut_spec` back to `null` reverts immediately to `spec` ("Boot cluster prompt v2" & auto_discover=true)
    let (reverted, _) = store2
        .patch_cluster(PatchClusterRequest {
            metadata: None,
            mut_spec: Some(ClusterMutSpecPatch {
                system_prompt: Some(None),
                default_model: Some(None),
                auto_discover_models: Some(None),
                models: Some(None),
                ..Default::default()
            }),
        })
        .unwrap();
    assert_eq!(
        reverted.status.effective_system_prompt,
        "Boot cluster prompt v2"
    );
    assert!(reverted.status.effective_auto_discover_models);
    assert_eq!(
        reverted.status.effective_default_model.as_deref(),
        Some("pinned-model")
    );
}
