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

    // 4. compute_effective_node_permissions merges spec.base_permissions + mut_spec.granted_permissions and prunes redundant file_read under file_write.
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
        ..Default::default()
    };
    let node_mut_spec = NodeMutSpec {
        granted_permissions: {
            let mut g = PermissionPolicyLayer::default();
            g.grant_capability(&CapabilityRequest::FileWrite {
                path: PathBuf::from("/models"),
            });
            g
        },
        ..Default::default()
    };
    let eff = compute_effective_node_permissions(&node_spec, &node_mut_spec);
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

    let node_spec = NodeSpec {
        base_taints: vec![t1.clone()],
        ..Default::default()
    };
    let node_mut_spec = NodeMutSpec {
        taints: vec![t1.clone(), t3.clone()],
        ..Default::default()
    };
    assert_eq!(
        compute_effective_node_taints(&node_spec, &node_mut_spec),
        vec![t1, t3]
    );
}

#[test]
fn test_four_segment_node_status_merge_and_double_option_patch() {
    let mut meta = ObjectMeta::new("n1", ResourceVersion::new(1));
    meta.labels
        .insert("zone".to_string(), "override".to_string());
    meta.annotations
        .insert("note".to_string(), "hello".to_string());
    let spec = NodeSpec {
        labels: BTreeMap::from([
            ("zone".to_string(), "base".to_string()),
            ("gpu".to_string(), "gfx1151".to_string()),
        ]),
        node_prompt: Some("base prompt".to_string()),
        local_models: vec!["local-qwen".to_string()],
        local_default_model: Some("local-qwen".to_string()),
        use_cluster_models: true,
        max_concurrent_runners: 4,
        max_turns: Some(20),
        max_tool_calls_per_turn: 10,
        allowed_workspace_dirs: vec!["/base/ws".to_string()],
        max_cached_extension_versions: 3,
        ..Default::default()
    };
    let mut_spec = NodeMutSpec {
        node_prompt_override: Some("hot prompt".to_string()),
        max_concurrent_runners: Some(8),
        max_turns: Some(0), // unlimited override
        allowed_workspace_dirs: Some(vec!["/hot/ws".to_string()]),
        default_model: Some("cluster-gpt".to_string()),
        ..Default::default()
    };
    let now = chrono::Utc::now();
    let mut status = NodeStatus {
        phase: NodePhase::Ready,
        hostname: "h".to_string(),
        os: "linux".to_string(),
        arch: "x86_64".to_string(),
        effective_labels: BTreeMap::new(),
        local_models: vec![],
        use_cluster_models: true,
        supported_models: vec![],
        default_model: None,
        installed_extensions: vec![],
        allowed_workspace_dirs: vec![],
        effective_node_prompt: String::new(),
        effective_permissions: PermissionPolicyLayer::default(),
        effective_taints: vec![],
        max_concurrent_runners: 4,
        max_turns: None,
        max_tool_calls_per_turn: 10,
        max_cached_extension_versions: 3,
        active_runners: 0,
        last_heartbeat_at: now,
        lease_expires_at: now,
    };
    status.apply_merged_config(
        &meta,
        &spec,
        &mut_spec,
        &["cluster-gpt".to_string()],
        Some("cluster-gpt"),
    );
    assert_eq!(status.effective_labels["zone"], "override");
    assert_eq!(status.effective_labels["gpu"], "gfx1151");
    assert_eq!(status.effective_node_prompt, "hot prompt");
    assert_eq!(status.max_concurrent_runners, 8);
    assert_eq!(status.max_turns, None);
    assert_eq!(status.allowed_workspace_dirs, vec!["/hot/ws".to_string()]);
    assert_eq!(status.default_model.as_deref(), Some("cluster-gpt"));
    assert_eq!(
        status.supported_models,
        vec!["local-qwen".to_string(), "cluster-gpt".to_string()]
    );

    let patch: PatchNodeRequest = serde_json::from_str(
        r#"{"metadata":{"annotations":{"a":"b"}},"mut_spec":{"max_turns":null,"node_prompt_override":"x"}}"#,
    )
    .unwrap();
    assert_eq!(patch.metadata.unwrap().annotations.unwrap()["a"], "b");
    let ms = patch.mut_spec.unwrap();
    assert_eq!(ms.max_turns, Some(None));
    assert_eq!(ms.node_prompt_override, Some(Some("x".to_string())));
    assert_eq!(ms.default_model, None);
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

mod extension_registry;
