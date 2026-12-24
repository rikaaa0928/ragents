use super::*;
use openresponses_rust::Item;
use std::collections::BTreeMap;
use std::path::PathBuf;

#[test]
fn test_scheduling_mode_validation() {
    let valid_pinned = SchedulingMode::Pinned {
        node_id: NodeId::new("node_macbook"),
        workspace_path: PathBuf::from("/Users/dev/project"),
    };
    assert!(valid_pinned.validate().is_ok());

    let relative_pinned = SchedulingMode::Pinned {
        node_id: NodeId::new("node_macbook"),
        workspace_path: PathBuf::from("relative/path"),
    };
    assert!(matches!(
        relative_pinned.validate(),
        Err(ProtocolValidationError::InvalidPinnedWorkspace(_))
    ));

    let bad_node_id = SchedulingMode::Pinned {
        node_id: NodeId::new("../bad_id"),
        workspace_path: PathBuf::from("/Users/dev/project"),
    };
    assert!(matches!(
        bad_node_id.validate(),
        Err(ProtocolValidationError::InvalidIdentifier(_))
    ));

    let floating = SchedulingMode::Floating {
        node_selector: BTreeMap::new(),
    };
    assert!(floating.validate().is_ok());
}

#[test]
fn test_config_revision_content_addressed_sha256_stability() {
    let ext1 = ExtensionSpec {
        name: "shell".to_string(),
        path: "extensions/shell.wasm".to_string(),
        version: "1.0.0".to_string(),
        sha256: "abc".to_string(),
        enabled: true,
        config: serde_json::json!({"b": 2, "a": 1}),
        allowed_dirs: vec![],
        filter_env: vec![],
    };
    let ext2 = ExtensionSpec {
        name: "shell".to_string(),
        path: "extensions/shell.wasm".to_string(),
        version: "1.0.0".to_string(),
        sha256: "abc".to_string(),
        enabled: true,
        config: serde_json::json!({"a": 1, "b": 2}),
        allowed_dirs: vec![],
        filter_env: vec![],
    };

    let rev1 = ConfigRevision::new_merged(
        "You are helpful.".to_string(),
        ModelRequestSpec {
            name: "gpt-4.1".to_string(),
            temperature: Some(0.2),
            max_output_tokens: Some(4096),
            reasoning: None,
            built_in_tools: vec![],
        },
        vec![ext1],
    );

    let rev2 = ConfigRevision::new_merged(
        "You are helpful.".to_string(),
        ModelRequestSpec {
            name: "gpt-4.1".to_string(),
            temperature: Some(0.2),
            max_output_tokens: Some(4096),
            reasoning: None,
            built_in_tools: vec![],
        },
        vec![ext2],
    );

    assert_eq!(rev1.config_ref, rev2.config_ref);
    assert!(rev1.config_ref.as_str().starts_with("cfg_sha256:"));
}

#[test]
fn test_openresponses_item_batch_roundtrip() {
    let item = Item::user_message("hello ragents cluster");
    let batch = ItemBatch {
        session_id: SessionId::generate(),
        batch_seq: BatchSeq::new(0),
        first_local_item_seq: LocalItemSeq::new(0),
        kind: ItemBatchKind::Input,
        activation_id: ActivationId::generate(),
        turn_id: None,
        response_id: None,
        view_mode_placeholder: None,
        created_at: chrono::Utc::now(),
        items: vec![item],
    };

    assert_eq!(batch.last_local_item_seq(), LocalItemSeq::new(0));
    let json = serde_json::to_string(&batch).expect("serialize batch");
    let decoded: ItemBatch = serde_json::from_str(&json).expect("deserialize batch");
    assert_eq!(batch, decoded);
}

#[test]
fn test_session_source_validation() {
    let valid_src = SessionSource {
        kind: SessionSourceKind::ForkedFrom,
        session_id: SessionId::new("sess_123"),
        from_context_pos: ContextPos::new(0),
        through_context_pos: ContextPos::new(10),
    };
    assert!(valid_src.validate().is_ok());

    let invalid_src = SessionSource {
        kind: SessionSourceKind::ForkedFrom,
        session_id: SessionId::new("sess_123"),
        from_context_pos: ContextPos::new(12),
        through_context_pos: ContextPos::new(5),
    };
    assert!(matches!(
        invalid_src.validate(),
        Err(ProtocolValidationError::InvalidSourceRange {
            from: 12,
            through: 5
        })
    ));
}

#[test]
fn test_permission_policy_layer_prunes_redundant_and_subsumed_rules() {
    // 1. Same-layer pruning: broader directory subsumes narrower subdirectory; sibling prefix preserved.
    let mut layer = PermissionPolicyLayer::default();
    layer.grant_capability(&CapabilityRequest::FileRead {
        path: PathBuf::from("/var/home/rikaaa0928/src/minimax/ComfyUI/"),
    });
    layer.grant_capability(&CapabilityRequest::FileRead {
        path: PathBuf::from("/var/home/rikaaa0928/src/minimax2"),
    });
    layer.grant_capability(&CapabilityRequest::FileRead {
        path: PathBuf::from("/var/home/rikaaa0928/src/minimax"),
    });
    assert_eq!(
        layer.file_read.as_ref().and_then(|r| r.allow.as_deref()),
        Some(
            &[
                "/var/home/rikaaa0928/src/minimax2".to_string(),
                "/var/home/rikaaa0928/src/minimax".to_string()
            ][..]
        )
    );

    // 2. Cross-layer pruning: AllowWorkspace subsumes AllowSession in matching category only.
    let mut workspace = PermissionPolicyLayer::default();
    workspace.grant_capability(&CapabilityRequest::FileRead {
        path: PathBuf::from("/var/home/rikaaa0928/models/readonly_sub"),
    });
    workspace.grant_capability(&CapabilityRequest::FileWrite {
        path: PathBuf::from("/var/home/rikaaa0928/models/anima"),
    });
    workspace.grant_capability(&CapabilityRequest::FileRead {
        path: PathBuf::from("/var/home/rikaaa0928/src/minimax"),
    });

    let mut session = PermissionPolicyLayer {
        file_read: Some(RuleSet {
            allow: Some(vec![
                "/var/home/rikaaa0928/src/minimax/ComfyUI".to_string(),
                "/var/home/rikaaa0928/src/other".to_string(),
            ]),
            deny: Some(vec!["/var/home/rikaaa0928/src/minimax/secret".to_string()]),
            default: None,
        }),
        file_write: Some(RuleSet {
            allow: Some(vec!["/var/home/rikaaa0928/src/minimax/out".to_string()]),
            deny: None,
            default: None,
        }),
        ..Default::default()
    };

    assert!(session.prune_subsumed_by(&workspace));
    // file_read minimax/ComfyUI is removed; other is kept; deny is never removed by allow!
    assert_eq!(
        session.file_read.as_ref().and_then(|r| r.allow.as_deref()),
        Some(&["/var/home/rikaaa0928/src/other".to_string()][..])
    );
    assert_eq!(
        session.file_read.as_ref().and_then(|r| r.deny.as_deref()),
        Some(&["/var/home/rikaaa0928/src/minimax/secret".to_string()][..])
    );
    // workspace only granted FileRead on minimax, NOT FileWrite, so session file_write must remain!
    assert_eq!(
        session.file_write.as_ref().and_then(|r| r.allow.as_deref()),
        Some(&["/var/home/rikaaa0928/src/minimax/out".to_string()][..])
    );

    // 3. AllowNode subsumes matching category in AllowWorkspace and preserves other categories.
    let mut node_grant = PermissionPolicyLayer::default();
    node_grant.grant_capability(&CapabilityRequest::FileRead {
        path: PathBuf::from("/var/home/rikaaa0928/models"),
    });
    assert!(workspace.prune_subsumed_by(&node_grant));
    assert_eq!(
        workspace
            .file_read
            .as_ref()
            .and_then(|r| r.allow.as_deref()),
        Some(&["/var/home/rikaaa0928/src/minimax".to_string()][..])
    );
    assert_eq!(
        workspace
            .file_write
            .as_ref()
            .and_then(|r| r.allow.as_deref()),
        Some(&["/var/home/rikaaa0928/models/anima".to_string()][..])
    );

    // 4. System executable protection and HTTP wildcard subsumption.
    let mut sess_bins = PermissionPolicyLayer::default();
    sess_bins.grant_capability(&CapabilityRequest::FileRead {
        path: PathBuf::from("/usr/bin/sudo"),
    });
    sess_bins.grant_capability(&CapabilityRequest::Http {
        scheme: "https".to_string(),
        host: "api.sub.example.com".to_string(),
        port: None,
        method: "GET".to_string(),
    });
    sess_bins.grant_capability(&CapabilityRequest::Http {
        scheme: "https".to_string(),
        host: "other.org".to_string(),
        port: None,
        method: "GET".to_string(),
    });

    let mut parent_node = PermissionPolicyLayer::default();
    parent_node.grant_capability(&CapabilityRequest::FileRead {
        path: PathBuf::from("/usr/bin"),
    });
    parent_node.grant_capability(&CapabilityRequest::Http {
        scheme: "https".to_string(),
        host: "*.example.com".to_string(),
        port: None,
        method: "GET".to_string(),
    });

    assert!(sess_bins.prune_subsumed_by(&parent_node));
    // /usr/bin parent must NOT remove /usr/bin/sudo (requires exact setuid match)
    assert_eq!(
        sess_bins
            .file_read
            .as_ref()
            .and_then(|r| r.allow.as_deref()),
        Some(&["/usr/bin/sudo".to_string()][..])
    );
    // *.example.com subsumes api.sub.example.com but preserves other.org
    assert_eq!(
        sess_bins
            .http_hosts
            .as_ref()
            .and_then(|r| r.allow.as_deref()),
        Some(&["other.org".to_string()][..])
    );

    // Exact /usr/bin/sudo at higher level DOES subsume /usr/bin/sudo at lower level.
    parent_node.grant_capability(&CapabilityRequest::FileRead {
        path: PathBuf::from("/usr/bin/sudo"),
    });
    assert!(sess_bins.prune_subsumed_by(&parent_node));
    assert!(sess_bins.file_read.is_none());
}

#[test]
fn test_write_subsumes_read_and_respects_write_deny_on_merge_and_prune() {
    // 1. grant_capability(FileWrite) does NOT duplicate into file_read and prunes narrower file_read.
    let mut layer = PermissionPolicyLayer::default();
    layer.grant_capability(&CapabilityRequest::FileRead {
        path: PathBuf::from("/data/models/sub"),
    });
    layer.grant_capability(&CapabilityRequest::FileRead {
        path: PathBuf::from("/data/other"),
    });
    layer.grant_capability(&CapabilityRequest::FileWrite {
        path: PathBuf::from("/data/models"),
    });
    assert_eq!(
        layer.file_write.as_ref().and_then(|r| r.allow.as_deref()),
        Some(&["/data/models".to_string()][..])
    );
    assert_eq!(
        layer.file_read.as_ref().and_then(|r| r.allow.as_deref()),
        Some(&["/data/other".to_string()][..])
    );

    // 2. Higher FileWrite prunes lower FileRead, while higher FileRead NEVER prunes lower FileWrite.
    let mut higher = PermissionPolicyLayer::default();
    higher.grant_capability(&CapabilityRequest::FileWrite {
        path: PathBuf::from("/srv/shared"),
    });
    higher.grant_capability(&CapabilityRequest::FileRead {
        path: PathBuf::from("/srv/readonly"),
    });

    let mut lower = PermissionPolicyLayer {
        file_read: Some(RuleSet {
            allow: Some(vec![
                "/srv/shared/logs".to_string(),
                "/srv/locked/readme.txt".to_string(),
            ]),
            deny: None,
            default: None,
        }),
        file_write: Some(RuleSet {
            allow: Some(vec!["/srv/readonly/out".to_string()]),
            deny: None,
            default: None,
        }),
        ..Default::default()
    };
    assert!(lower.prune_subsumed_by(&higher));
    assert_eq!(
        lower.file_read.as_ref().and_then(|r| r.allow.as_deref()),
        Some(&["/srv/locked/readme.txt".to_string()][..])
    );
    assert_eq!(
        lower.file_write.as_ref().and_then(|r| r.allow.as_deref()),
        Some(&["/srv/readonly/out".to_string()][..])
    );

    // 3. Multi-layer merge with file_write.deny on a later layer must NOT lose lower file_read inside write-denied subtree!
    let mut node_layer = PermissionPolicyLayer::default();
    node_layer.grant_capability(&CapabilityRequest::FileWrite {
        path: PathBuf::from("/data"),
    });
    let mut ws_layer = PermissionPolicyLayer {
        file_read: Some(RuleSet {
            allow: Some(vec![
                "/data/normal/file".to_string(),
                "/data/locked/readme".to_string(),
            ]),
            deny: None,
            default: None,
        }),
        ..Default::default()
    };
    let session_layer = PermissionPolicyLayer {
        file_write: Some(RuleSet {
            allow: None,
            deny: Some(vec!["/data/locked".to_string()]),
            default: None,
        }),
        ..Default::default()
    };

    // Merging across layers preserves ws_layer's read until final prune sees session's write deny.
    let mut merged = node_layer.clone();
    merged.merge_from(&ws_layer);
    merged.merge_from(&session_layer);
    merged.prune_redundant();
    assert_eq!(
        merged.file_read.as_ref().and_then(|r| r.allow.as_deref()),
        Some(&["/data/locked/readme".to_string()][..])
    );

    // And pruning ws_layer with extra_write_denies from session/node preserves /data/locked/readme!
    assert!(
        ws_layer.prune_subsumed_by_with_write_denies(&node_layer, &["/data/locked".to_string()])
    );
    assert_eq!(
        ws_layer.file_read.as_ref().and_then(|r| r.allow.as_deref()),
        Some(&["/data/locked/readme".to_string()][..])
    );

    // 4. NodeSpec::effective_permissions merges base + granted and prunes redundant file_read under file_write.
    let node_spec = NodeSpec {
        base_permissions: PermissionPolicyLayer {
            file_read: Some(RuleSet {
                allow: Some(vec![".".to_string(), "/models/sub".to_string()]),
                deny: None,
                default: Some(DefaultPermissionDecision::Ask),
            }),
            file_write: Some(RuleSet {
                allow: Some(vec![".".to_string()]),
                deny: None,
                default: Some(DefaultPermissionDecision::Ask),
            }),
            ..Default::default()
        },
        granted_permissions: {
            let mut g = PermissionPolicyLayer::default();
            g.grant_capability(&CapabilityRequest::FileWrite {
                path: PathBuf::from("/models"),
            });
            g
        },
        ..Default::default()
    };
    let eff = node_spec.effective_permissions();
    assert_eq!(
        eff.file_read.as_ref().and_then(|r| r.allow.as_deref()),
        Some(&[".".to_string()][..])
    );
    assert_eq!(
        eff.file_write.as_ref().and_then(|r| r.allow.as_deref()),
        Some(&[".".to_string(), "/models".to_string()][..])
    );
}

#[test]
fn test_taint_and_toleration_matching_and_parsing() {
    let t1 = parse_taint_str("ragents.io/parallel=exp-1:no_schedule").unwrap();
    assert_eq!(t1.key, "ragents.io/parallel");
    assert_eq!(t1.value.as_deref(), Some("exp-1"));
    assert_eq!(t1.effect, TaintEffect::NoSchedule);

    let t2 = parse_taint_str("dedicated=gpu:NoExecute").unwrap();
    assert_eq!(t2.effect, TaintEffect::NoExecute);

    let t3 = parse_taint_str("soft-drain:prefer_no_schedule").unwrap();
    assert_eq!(t3.value, None);
    assert_eq!(t3.effect, TaintEffect::PreferNoSchedule);

    let tol_exact = parse_toleration_str("ragents.io/parallel=exp-1:no_schedule").unwrap();
    assert!(tol_exact.matches(&t1));
    assert!(!tol_exact.matches(&t2));

    let tol_exists_key = parse_toleration_str("ragents.io/parallel:exists").unwrap();
    assert!(tol_exists_key.matches(&t1));
    assert!(!tol_exists_key.matches(&t2));

    let tol_wildcard = parse_toleration_str("*").unwrap();
    assert!(tol_wildcard.matches(&t1));
    assert!(tol_wildcard.matches(&t2));
    assert!(tol_wildcard.matches(&t3));

    let taints = vec![t1.clone(), t3.clone()];
    assert!(!tolerates_all_blocking_taints(&taints, &[]));
    assert!(tolerates_all_blocking_taints(&taints, &[tol_exact]));
    assert_eq!(untolerated_prefer_no_schedule_count(&taints, &[]), 1);

    let node = NodeSpec {
        base_taints: vec![t1.clone()],
        taints: vec![t1.clone(), t3.clone()],
        ..Default::default()
    };
    assert_eq!(node.effective_taints(), vec![t1, t3]);
}

#[test]
fn test_permission_policy_deny_on_ask_merge_and_prune() {
    let mut base = PermissionPolicyLayer {
        deny_on_ask: Some(true),
        ..Default::default()
    };
    assert!(!base.is_empty());

    let mut session = PermissionPolicyLayer {
        deny_on_ask: Some(true),
        ..Default::default()
    };
    assert!(session.prune_subsumed_by(&base));
    assert!(session.is_empty());

    let override_false = PermissionPolicyLayer {
        deny_on_ask: Some(false),
        ..Default::default()
    };
    base.merge_from(&override_false);
    assert_eq!(base.deny_on_ask, Some(false));
}

#[test]
fn test_permission_policy_is_filesystem_without_ask() {
    let default_ask = PermissionPolicyLayer::default();
    assert!(!default_ask.is_filesystem_without_ask());

    let allow_all_defaults = PermissionPolicyLayer {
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
            default: Some(DefaultPermissionDecision::Ask),
        }),
        deny_on_ask: None,
    };
    assert!(allow_all_defaults.is_filesystem_without_ask());

    let wildcard_allows = PermissionPolicyLayer {
        file_read: Some(RuleSet {
            deny: None,
            allow: Some(vec!["*".to_string()]),
            default: Some(DefaultPermissionDecision::Ask),
        }),
        file_write: Some(RuleSet {
            deny: None,
            allow: Some(vec!["*".to_string()]),
            default: None,
        }),
        command_work_dir: Some(RuleSet {
            deny: None,
            allow: Some(vec!["*".to_string()]),
            default: None,
        }),
        http_hosts: None,
        deny_on_ask: None,
    };
    assert!(wildcard_allows.is_filesystem_without_ask());

    let partial_ask = PermissionPolicyLayer {
        file_write: Some(RuleSet {
            deny: None,
            allow: Some(vec![".".to_string()]),
            default: Some(DefaultPermissionDecision::Ask),
        }),
        ..allow_all_defaults
    };
    assert!(!partial_ask.is_filesystem_without_ask());
}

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
    assert!(validate_session_extension_overrides(&cluster, &node_extra, &ok_session).is_ok());

    let merged = merge_extensions_for_activation(
        &cluster,
        &node_extra,
        &node_overrides,
        &ok_session,
        &[],
        &[],
    );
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
        validate_session_extension_overrides(&cluster, &node_extra, &dup_override),
        Err(ProtocolValidationError::InvalidExtensionId(_))
    ));

    // Unknown extension is rejected
    let unknown_override = vec![SessionExtensionOverride::new(
        CanonicalExtensionId::parse("chatroom:nonexistent").unwrap(),
    )];
    assert!(matches!(
        validate_session_extension_overrides(&cluster, &node_extra, &unknown_override),
        Err(ProtocolValidationError::UnknownExtension(_))
    ));
}

#[test]
fn test_session_local_dev_requires_pinned_and_repo_collection_rejects_local() {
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

    let floating_with_dev = SessionSpec {
        scheduling: SchedulingMode::Floating {
            node_selector: BTreeMap::new(),
        },
        sources: vec![],
        producer: None,
        desired_phase: DesiredSessionPhase::Open,
        system_prompt: None,
        model: None,
        extensions: vec![],
        local_dev_extensions: vec![LocalDevExtensionSpec {
            id: CanonicalExtensionId::local_dev("my-ext").unwrap(),
            dir: PathBuf::from("/tmp/my-ext"),
            enabled: true,
            config: serde_json::json!({}),
            allowed_dirs: vec![],
            filter_env: vec![],
        }],
        permissions: PermissionPolicyLayer::default(),
        extra_tmp_dirs: vec![],
        tolerations: vec![],
    };
    assert!(matches!(
        floating_with_dev.validate(),
        Err(ProtocolValidationError::LocalDevRequiresPinnedNode(_))
    ));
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
