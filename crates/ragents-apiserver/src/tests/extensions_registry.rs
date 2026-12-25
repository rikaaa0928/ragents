use super::*;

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
            PatchNodeRequest {
                mut_spec: Some(NodeMutSpecPatch {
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
                }),
                ..Default::default()
            },
        )
        .unwrap();

    let (_created, dispatches) = store
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_merge")),
            metadata: CreateMetadata::default(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_merge"),
                    workspace_path: PathBuf::from("/tmp"),
                },
                sources: vec![],
                producer: None,
            },
            mut_spec: SessionMutSpec {
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![
                    SessionExtensionOverride::new(CanonicalExtensionId::parse("shell").unwrap())
                        .with_enabled(true)
                        .with_config_patch(serde_json::json!({ "timeout_ms": 9999 })),
                    SessionExtensionOverride::new(CanonicalExtensionId::local_dev("dbg").unwrap())
                        .with_config_patch(serde_json::json!({ "level": "trace" })),
                ],
                ..Default::default()
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text("hello")),
        })
        .unwrap();

    // Floating session with node_selector validates node-level extensions even before bound_node_id is assigned
    let (_created_float, _) = store
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_merge_float")),
            metadata: CreateMetadata::default(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Floating {
                    node_selector: BTreeMap::new(),
                },
                sources: vec![],
                producer: None,
            },
            mut_spec: SessionMutSpec {
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![SessionExtensionOverride::new(
                    CanonicalExtensionId::local_dev("dbg").unwrap(),
                )
                .with_config_patch(serde_json::json!({ "level": "info" }))],
                ..Default::default()
            },
            initial_message: None,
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
    assert_eq!(dbg_eff.config["verbose"], true);
    assert_eq!(dbg_eff.config["level"], "trace");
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
            PatchNodeRequest {
                mut_spec: Some(NodeMutSpecPatch {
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
                }),
                ..Default::default()
            },
        )
        .unwrap();
    let patched_node = store.get_node(&NodeId::new("node_iso")).unwrap().unwrap();
    let (_, _ics, node_artifacts) = store
        .resolve_node_startup_extensions(&patched_node.mut_spec)
        .unwrap();
    assert_eq!(node_artifacts.len(), 1);
    assert_eq!(node_artifacts[0].version, SemVer::parse("1.2.0").unwrap());
    assert_eq!(node_artifacts[0].sha256, "e".repeat(64));

    // Invalid sha256 or empty interceptor id in patch_node is rejected
    assert!(matches!(
        store.patch_node(
            &NodeId::new("node_iso"),
            PatchNodeRequest {
                mut_spec: Some(NodeMutSpecPatch {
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
                }),
                ..Default::default()
            },
        ),
        Err(StoreError::Validation(_))
    ));
    assert!(matches!(
        store.patch_node(
            &NodeId::new("node_iso"),
            PatchNodeRequest {
                mut_spec: Some(NodeMutSpecPatch {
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
                }),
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
            metadata: CreateMetadata::default(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_iso"),
                    workspace_path: PathBuf::from("/tmp"),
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
            .json(&PatchNodeRequest {
                mut_spec: Some(NodeMutSpecPatch {
                    unschedulable: Some(true),
                    ..Default::default()
                }),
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
                metadata: CreateMetadata::default(),
                spec: SessionSpec {
                    scheduling: SchedulingMode::Pinned {
                        node_id: NodeId::new("node_iso"),
                        workspace_path: PathBuf::from("/tmp"),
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
            .json(&PatchSessionRequest {
                mut_spec: Some(SessionMutSpecPatch {
                    extensions: Some(vec![SessionExtensionOverride::new(
                        CanonicalExtensionId::parse("shell").unwrap()
                    )
                    .with_enabled(false)]),
                    ..Default::default()
                }),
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
        system_prompt: None,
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
    let (_, ics, artifacts) = store
        .resolve_node_startup_extensions(&node.mut_spec)
        .unwrap();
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
