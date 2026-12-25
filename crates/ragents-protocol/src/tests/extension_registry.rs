use super::*;

#[test]
fn test_canonical_extension_id_docker_rules() {
    let sh = CanonicalExtensionId::parse("shell").unwrap();
    let def_sh = CanonicalExtensionId::parse("default:shell").unwrap();
    assert_eq!(sh, def_sh);
    assert_eq!(sh.repo, "default");
    assert_eq!(sh.name, "shell");
    assert_eq!(sh.display_name(), "shell");
    assert_eq!(sh.canonical_full(), "default:shell");

    let br = CanonicalExtensionId::parse("chatroom:browser").unwrap();
    assert_eq!(br.repo, "chatroom");
    assert_eq!(br.name, "browser");
    assert_eq!(br.display_name(), "chatroom:browser");
    assert_eq!(serde_json::to_string(&br).unwrap(), "\"chatroom:browser\"");
    assert_eq!(serde_json::to_string(&sh).unwrap(), "\"shell\"");

    let (parsed_id, ver_req) =
        CanonicalExtensionId::parse_with_version("chatroom:browser@1.x").unwrap();
    assert_eq!(parsed_id, br);
    assert_eq!(ver_req, Some(ExtensionVersionReq::Major(1)));

    assert!(CanonicalExtensionId::parse("").is_err());
    assert!(CanonicalExtensionId::parse(":shell").is_err());
    assert!(CanonicalExtensionId::parse("a:b:c").is_err());
    assert!(CanonicalExtensionId::parse("BadUpper").is_err());
    assert!(CanonicalExtensionId::parse("shell@1.0.0").is_err());
}

#[test]
fn test_semver_and_go_style_upgrade_resolution() {
    let mut versions = BTreeMap::new();
    let mk_ver = |sha: &str, yanked: bool| RegistryPackageVersion {
        wit_version: "^1.0.0".to_string(),
        wasm_url: format!("https://example.com/{sha}.wasm"),
        mirrors: vec![],
        sha256: sha.to_string(),
        size_bytes: 100,
        yanked,
        defaults: ExtensionDefaults::default(),
        config_schema: None,
        security: ExtensionSecurityConfig::default(),
    };
    versions.insert("1.0.0".to_string(), mk_ver("sha100", false));
    versions.insert("1.2.0".to_string(), mk_ver("sha120", false));
    versions.insert("1.3.0".to_string(), mk_ver("sha130", true));
    versions.insert("2.0.0".to_string(), mk_ver("sha200", false));

    let pkg = RegistryPackageJson {
        name: "shell".to_string(),
        kind: ExtensionKind::SessionWasm,
        description: String::new(),
        latest: SemVer::parse("2.0.0").unwrap(),
        versions,
    };

    let (v1, _) = pkg.resolve(&ExtensionVersionReq::Major(1)).unwrap();
    assert_eq!(v1, SemVer::parse("1.2.0").unwrap());

    let (v_lat, _) = pkg.resolve(&ExtensionVersionReq::Latest).unwrap();
    assert_eq!(v_lat, SemVer::parse("2.0.0").unwrap());

    // Upgrade from 1.0.0 stays within major 1 unless explicitly crossing major
    let cur = SemVer::parse("1.0.0").unwrap();
    let (up_compat, _) = pkg.resolve_upgrade(&cur, None, false).unwrap();
    assert_eq!(up_compat, SemVer::parse("1.2.0").unwrap());

    let (up_major2, _) = pkg.resolve_upgrade(&cur, Some(2), false).unwrap();
    assert_eq!(up_major2, SemVer::parse("2.0.0").unwrap());

    assert!(SemVer::parse("1.2").is_err());
    assert!(SemVer::parse("01.2.3").is_err());
}

#[test]
fn test_three_tier_extension_merge_and_validation() {
    let shell_id = CanonicalExtensionId::parse("shell").unwrap();
    let perm_id = CanonicalExtensionId::parse("permissions").unwrap();
    let jira_id = CanonicalExtensionId::parse("acme:jira").unwrap();
    let node_only_id = CanonicalExtensionId::parse("node:custom").unwrap();

    let cluster = vec![
        ClusterExtensionSpec {
            id: shell_id.clone(),
            kind: ExtensionKind::SessionWasm,
            version: SemVer::parse("1.0.0").unwrap(),
            version_track: Some("1.x".to_string()),
            wasm_url: "https://example.com/shell.wasm".to_string(),
            mirrors: vec![],
            sha256: "sha_shell".to_string(),
            wit_version: "^1.0.0".to_string(),
            enabled: true,
            config: serde_json::json!({ "timeout": 600, "max_lines": 2000 }),
            allowed_dirs: vec!["/cluster/shared".to_string()],
            filter_env: vec!["CLUSTER_SECRET".to_string()],
        },
        ClusterExtensionSpec {
            id: perm_id.clone(),
            kind: ExtensionKind::SessionWasm,
            version: SemVer::parse("1.0.0").unwrap(),
            version_track: None,
            wasm_url: "https://example.com/permissions.wasm".to_string(),
            mirrors: vec![],
            sha256: "sha_perm".to_string(),
            wit_version: "^1.0.0".to_string(),
            enabled: true,
            config: serde_json::json!({}),
            allowed_dirs: vec![],
            filter_env: vec![],
        },
        ClusterExtensionSpec {
            id: jira_id.clone(),
            kind: ExtensionKind::SessionWasm,
            version: SemVer::parse("1.1.0").unwrap(),
            version_track: None,
            wasm_url: "https://example.com/jira.wasm".to_string(),
            mirrors: vec![],
            sha256: "sha_jira".to_string(),
            wit_version: "^1.0.0".to_string(),
            enabled: false,
            config: serde_json::json!({ "base_url": "https://jira.internal", "timeout": 30 }),
            allowed_dirs: vec![],
            filter_env: vec!["JIRA_TOKEN".to_string()],
        },
    ];

    let node_extra = vec![ClusterExtensionSpec {
        id: node_only_id.clone(),
        kind: ExtensionKind::SessionWasm,
        version: SemVer::parse("0.2.0").unwrap(),
        version_track: None,
        wasm_url: "https://example.com/node_custom.wasm".to_string(),
        mirrors: vec![],
        sha256: "sha_node".to_string(),
        wit_version: "^1.0.0".to_string(),
        enabled: true,
        config: serde_json::json!({ "mode": "node" }),
        allowed_dirs: vec![],
        filter_env: vec![],
    }];

    let node_overrides = vec![NodeExtensionOverride {
        id: shell_id.clone(),
        enabled: None,
        config_patch: Some(serde_json::json!({ "timeout": 300 })),
        extra_allowed_dirs: vec!["/node/tools".to_string()],
        extra_filter_env: vec!["NODE_SECRET".to_string()],
    }];

    let ok_session = vec![
        SessionExtensionOverride::new(shell_id.clone())
            .with_config_patch(serde_json::json!({ "max_lines": 500 })),
        SessionExtensionOverride::new(jira_id.clone())
            .with_enabled(true)
            .with_config_patch(serde_json::json!({
                "base_url": "https://jira.room-specific.internal",
                "timeout": 10
            })),
        SessionExtensionOverride::new(perm_id.clone()).with_enabled(false),
        SessionExtensionOverride::new(node_only_id.clone())
            .with_config_patch(serde_json::json!({ "extra": 1 })),
    ];
    assert!(validate_session_extension_overrides(&cluster, &node_extra, &[], &ok_session).is_ok());

    let merged =
        merge_extensions_for_activation(&cluster, &node_extra, &node_overrides, &ok_session, &[]);
    let shell_eff = merged.iter().find(|e| e.id == shell_id).unwrap();
    assert_eq!(
        shell_eff.config,
        serde_json::json!({ "timeout": 300, "max_lines": 500 })
    );
    assert_eq!(
        shell_eff.allowed_dirs,
        vec!["/cluster/shared".to_string(), "/node/tools".to_string()]
    );
    assert_eq!(
        shell_eff.filter_env,
        vec!["CLUSTER_SECRET".to_string(), "NODE_SECRET".to_string()]
    );
    assert!(!merged.iter().find(|e| e.id == perm_id).unwrap().enabled);
    assert_eq!(
        merged.iter().find(|e| e.id == jira_id).unwrap().config,
        serde_json::json!({ "base_url": "https://jira.room-specific.internal", "timeout": 10 })
    );
    assert_eq!(
        merged.iter().find(|e| e.id == node_only_id).unwrap().config,
        serde_json::json!({ "mode": "node", "extra": 1 })
    );

    // Duplicate session override is rejected
    let dup_override = vec![
        SessionExtensionOverride::new(shell_id.clone()),
        SessionExtensionOverride::new(shell_id.clone()),
    ];
    assert!(matches!(
        validate_session_extension_overrides(&cluster, &node_extra, &[], &dup_override),
        Err(ProtocolValidationError::InvalidExtensionId(_))
    ));

    // Unknown extension is rejected
    let unknown_override = vec![SessionExtensionOverride::new(
        CanonicalExtensionId::parse("chatroom:nonexistent").unwrap(),
    )];
    assert!(matches!(
        validate_session_extension_overrides(&cluster, &node_extra, &[], &unknown_override),
        Err(ProtocolValidationError::UnknownExtension(_))
    ));
}

#[test]
fn test_node_local_dev_supports_session_overrides_and_repo_collection_rejects_local() {
    let mut bad_coll = RepoCollectionSpec {
        schema_version: 1,
        repositories: vec![ExtensionRepoEntry {
            name: "local".to_string(),
            index_url: "https://example.com/index.json".to_string(),
            enabled: true,
            allow: vec![],
            deny: vec![],
        }],
    };
    assert!(bad_coll.validate().is_err());

    bad_coll.repositories[0].name = "default".to_string();
    assert!(bad_coll.validate().is_ok());

    let local_id = CanonicalExtensionId::local_dev("my-ext").unwrap();
    let node_local = vec![LocalDevExtensionSpec {
        id: local_id.clone(),
        dir: PathBuf::from("/tmp/my-ext"),
        enabled: false,
        config: serde_json::json!({ "base": 1, "keep": true }),
        allowed_dirs: vec!["/opt/local".to_string()],
        filter_env: vec!["LOCAL_SECRET".to_string()],
    }];
    let sess_ov = vec![SessionExtensionOverride::new(local_id.clone())
        .with_enabled(true)
        .with_config_patch(serde_json::json!({ "base": 2, "extra": "ok" }))];

    // Rejected when target node does not have that local_dev extension mounted
    assert!(matches!(
        validate_session_extension_overrides(&[], &[], &[], &sess_ov),
        Err(ProtocolValidationError::UnknownExtension(_))
    ));

    // Accepted and merged when mounted on the target node
    assert!(validate_session_extension_overrides(&[], &[], &node_local, &sess_ov).is_ok());
    let merged = merge_extensions_for_activation(&[], &[], &[], &sess_ov, &node_local);
    assert_eq!(merged.len(), 1);
    assert!(merged[0].enabled);
    assert_eq!(
        merged[0].config,
        serde_json::json!({ "base": 2, "keep": true, "extra": "ok" })
    );
    assert_eq!(merged[0].allowed_dirs, vec!["/opt/local".to_string()]);
    assert_eq!(merged[0].filter_env, vec!["LOCAL_SECRET".to_string()]);
}

#[test]
fn test_extension_repo_allow_and_deny_filter_matching_and_validation() {
    // 1. Empty allow & deny permits everything
    let open_repo = ExtensionRepoEntry {
        name: "default".to_string(),
        index_url: "https://example.com/index.json".to_string(),
        enabled: true,
        allow: vec![],
        deny: vec![],
    };
    assert!(open_repo.validate().is_ok());
    assert!(open_repo.allows_extension("shell"));
    assert!(open_repo.allows_extension("authn"));

    // 2. Allowlist + blocklist precedence (deny overrides allow; wildcards * and ? supported)
    let filtered = ExtensionRepoEntry {
        name: "default".to_string(),
        index_url: "https://example.com/index.json".to_string(),
        enabled: true,
        allow: vec!["file_*".to_string(), "shell".to_string(), "sh?".to_string()],
        deny: vec!["file_danger*".to_string(), "sha".to_string()],
    };
    assert!(filtered.validate().is_ok());
    assert!(filtered.allows_extension("file_editor"));
    assert!(filtered.allows_extension("shell"));
    assert!(filtered.allows_extension("sh1"));
    assert!(!filtered.allows_extension("file_danger"));
    assert!(!filtered.allows_extension("file_danger_x"));
    assert!(!filtered.allows_extension("sha"));
    assert!(!filtered.allows_extension("compaction"));

    // 3. Deny-only acts as pure blocklist
    let deny_only = ExtensionRepoEntry {
        name: "default".to_string(),
        index_url: "https://example.com/index.json".to_string(),
        enabled: true,
        allow: vec![],
        deny: vec!["authn".to_string(), "*_beta".to_string()],
    };
    assert!(deny_only.allows_extension("shell"));
    assert!(!deny_only.allows_extension("authn"));
    assert!(!deny_only.allows_extension("tool_beta"));

    // 4. Validation rejects invalid patterns (empty, whitespace, ':', '@', uppercase)
    for bad_pat in ["", " ", "default:shell", "shell@1.0.0", "Shell", "a/b"] {
        let bad_allow = ExtensionRepoEntry {
            name: "default".to_string(),
            index_url: "https://example.com/index.json".to_string(),
            enabled: true,
            allow: vec![bad_pat.to_string()],
            deny: vec![],
        };
        assert!(
            bad_allow.validate().is_err(),
            "expected invalid allow pattern '{bad_pat}'"
        );
        let bad_deny = ExtensionRepoEntry {
            name: "default".to_string(),
            index_url: "https://example.com/index.json".to_string(),
            enabled: true,
            allow: vec![],
            deny: vec![bad_pat.to_string()],
        };
        assert!(
            bad_deny.validate().is_err(),
            "expected invalid deny pattern '{bad_pat}'"
        );
    }

    // 5. JSON default omission & roundtrip
    let parsed: RepoCollectionSpec = serde_json::from_value(serde_json::json!({
        "repositories": [{
            "name": "default",
            "index_url": "https://example.com/index.json",
            "enabled": true,
            "allow": ["shell", "file_*"],
            "deny": ["file_secret"]
        }]
    }))
    .unwrap();
    assert_eq!(parsed.repositories[0].allow, vec!["shell", "file_*"]);
    assert_eq!(parsed.repositories[0].deny, vec!["file_secret"]);
    let raw_open = serde_json::to_string(&open_repo).unwrap();
    assert!(!raw_open.contains("\"allow\""));
    assert!(!raw_open.contains("\"deny\""));
}

#[test]
fn test_cluster_status_merge_and_interceptor_session_labels_default() {
    let spec = ClusterSpec {
        system_prompt: "Base sys".to_string(),
        auto_discover_models: true,
        default_model: Some("spec-model".to_string()),
        providers: vec![ClusterProviderSpec {
            name: Some("rosetta".to_string()),
            base_url: "http://127.0.0.1:4000".to_string(),
            has_api_key: true,
            default_temperature: Some(0.2),
            default_max_output_tokens: Some(4096),
        }],
        models: BTreeMap::from([(
            "spec-model".to_string(),
            ClusterModelSpec {
                base_url: "http://127.0.0.1:4000".to_string(),
                has_api_key: true,
                default_temperature: Some(0.1),
                default_max_output_tokens: Some(2048),
            },
        )]),
        ..Default::default()
    };
    let mut mut_models = BTreeMap::new();
    mut_models.insert(
        "disc-hidden".to_string(),
        ClusterModelMutSpec {
            enabled: Some(false),
            ..Default::default()
        },
    );
    mut_models.insert(
        "custom-model".to_string(),
        ClusterModelMutSpec {
            provider: Some("rosetta".to_string()),
            default_temperature: Some(0.8),
            ..Default::default()
        },
    );
    let mut_spec = ClusterMutSpec {
        system_prompt: Some("Hot sys".to_string()),
        default_model: Some("custom-model".to_string()),
        models: Some(mut_models),
        ..Default::default()
    };
    let mut status = ClusterStatus::default();
    status.apply_merged_config(
        &spec,
        &mut_spec,
        &[DiscoveredClusterModelHint {
            id: "disc-hidden".to_string(),
            provider_name: Some("rosetta".to_string()),
            base_url: "http://127.0.0.1:4000".to_string(),
            has_api_key: true,
            default_temperature: Some(0.2),
            default_max_output_tokens: Some(4096),
            capabilities: vec![],
            owned_by: None,
        }],
        false,
    );
    assert_eq!(status.effective_system_prompt, "Hot sys");
    assert_eq!(
        status.effective_default_model.as_deref(),
        Some("custom-model")
    );
    assert_eq!(
        status.active_model_ids(),
        vec!["custom-model", "spec-model"]
    );
    let custom = &status.effective_models["custom-model"];
    assert_eq!(custom.origin, ClusterModelOrigin::MutSpec);
    assert_eq!(custom.base_url, "http://127.0.0.1:4000");
    assert_eq!(custom.default_temperature, Some(0.8));
    assert_eq!(custom.default_max_output_tokens, Some(4096));

    // Interceptor payloads default session_labels to empty when omitted
    let resp_input: ModelResponseInterceptInput = serde_json::from_value(serde_json::json!({
        "node_id": "n1",
        "session_id": "s1",
        "activation_id": "a1",
        "turn_id": "t1",
        "model_id": "m1",
        "duration_ms": 10,
        "response": {
            "id": "r1",
            "object": "response",
            "created_at": 1700000000,
            "status": "completed",
            "model": "m1",
            "output": [],
            "tools": [],
            "tool_choice": "auto",
            "truncation": "disabled",
            "parallel_tool_calls": true,
            "text": { "format": { "type": "text" } },
            "top_p": 1.0,
            "presence_penalty": 0.0,
            "frequency_penalty": 0.0,
            "top_logprobs": 0,
            "temperature": 1.0,
            "store": false,
            "background": false,
            "service_tier": "default",
            "metadata": {}
        }
    }))
    .unwrap();
    assert!(resp_input.session_labels.is_empty());

    let perm_input: PermissionInterceptInput = serde_json::from_value(serde_json::json!({
        "node_id": "n1",
        "session_id": "s1",
        "activation_id": "a1",
        "capability": { "type": "file_read", "path": "/tmp/a" },
        "reason": "test",
        "workspace_root": "/tmp"
    }))
    .unwrap();
    assert!(perm_input.session_labels.is_empty());
}
