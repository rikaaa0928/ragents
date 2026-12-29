use super::*;
use crate::config::{ApiserverExtensionsConfig, ApiserverInstallExtensionConfig};

fn write_repo_fixture(dir: &std::path::Path, repo_name: &str, ext_name: &str) -> String {
    let packages_dir = dir.join("packages");
    std::fs::create_dir_all(&packages_dir).unwrap();

    let sha = "e".repeat(64);
    let index_json = serde_json::json!({
        "schema_version": 1,
        "repo": {
            "name": repo_name,
            "description": "Mock repo"
        },
        "extensions": {
            ext_name: {
                "name": ext_name,
                "kind": "session_wasm",
                "latest": "0.1.0",
                "description": "Mock extension",
                "package_path": format!("packages/{ext_name}.json")
            }
        }
    });
    let index_path = dir.join("index.json");
    std::fs::write(
        &index_path,
        serde_json::to_string_pretty(&index_json).unwrap(),
    )
    .unwrap();

    let pkg_json = serde_json::json!({
        "name": ext_name,
        "kind": "session_wasm",
        "latest": "0.1.0",
        "versions": {
            "0.1.0": {
                "wasm_url": format!("blobs/{ext_name}-0.1.0.wasm"),
                "sha256": sha,
                "wit_version": "^1.0.0",
                "defaults": {
                    "enabled": true,
                    "config": { "mode": "fixture" }
                }
            }
        }
    });
    std::fs::write(
        packages_dir.join(format!("{ext_name}.json")),
        serde_json::to_string_pretty(&pkg_json).unwrap(),
    )
    .unwrap();

    format!("file://{}", index_path.display())
}

#[tokio::test]
async fn test_third_party_extensions_default_disabled_while_remaining_node_cached() {
    let tmp = tempfile::tempdir().unwrap();
    let default_dir = tmp.path().join("default_repo");
    let third_dir = tmp.path().join("third_party_repo");
    std::fs::create_dir_all(&default_dir).unwrap();
    std::fs::create_dir_all(&third_dir).unwrap();

    let default_idx = write_repo_fixture(&default_dir, "default", "shell");
    let third_idx = write_repo_fixture(&third_dir, "chatroom", "chatroom");

    let store = SqliteStore::open_in_memory().unwrap();
    let catalog = ClusterExtensionCatalog::new();
    let cfg = ApiserverExtensionsConfig {
        repositories: vec![
            ExtensionRepoEntry {
                name: "default".to_string(),
                index_url: default_idx,
                enabled: true,
                allow: vec![],
                deny: vec![],
            },
            ExtensionRepoEntry {
                name: "chatroom".to_string(),
                index_url: third_idx,
                enabled: true,
                allow: vec![],
                deny: vec![],
            },
        ],
        install: vec![
            ApiserverInstallExtensionConfig {
                id: CanonicalExtensionId::parse("default:shell").unwrap(),
                version: None,
                wasm_url: None,
                mirrors: vec![],
                sha256: None,
                wit_version: None,
                enabled: None,
                config: None,
                allowed_dirs: None,
                filter_env: None,
            },
            ApiserverInstallExtensionConfig {
                id: CanonicalExtensionId::parse("chatroom:chatroom").unwrap(),
                version: None,
                wasm_url: None,
                mirrors: vec![],
                sha256: None,
                wit_version: None,
                enabled: None,
                config: None,
                allowed_dirs: None,
                filter_env: None,
            },
            ApiserverInstallExtensionConfig {
                id: CanonicalExtensionId::parse("chatroom:direct_url").unwrap(),
                version: None,
                wasm_url: Some("https://example.invalid/direct.wasm".to_string()),
                mirrors: vec![],
                sha256: Some("f".repeat(64)),
                wit_version: None,
                enabled: None,
                config: None,
                allowed_dirs: None,
                filter_env: None,
            },
            ApiserverInstallExtensionConfig {
                id: CanonicalExtensionId::parse("chatroom:explicit_on").unwrap(),
                version: None,
                wasm_url: Some("https://example.invalid/explicit.wasm".to_string()),
                mirrors: vec![],
                sha256: Some("1".repeat(64)),
                wit_version: None,
                enabled: Some(true),
                config: None,
                allowed_dirs: None,
                filter_env: None,
            },
        ],
        ..Default::default()
    };

    catalog.seed_from_config(&cfg, &store).await.unwrap();

    let exts = store.get_cluster_extensions_snapshot().unwrap().extensions;
    let by_id = |id: &str| {
        exts.iter()
            .find(|e| e.id.canonical_full() == id)
            .unwrap()
            .clone()
    };

    // Official `default` repo respects `defaults.enabled = true`.
    assert!(by_id("default:shell").enabled);
    // Third-party extensions default to installed-but-disabled unless explicitly enabled.
    assert!(!by_id("chatroom:chatroom").enabled);
    assert!(!by_id("chatroom:direct_url").enabled);
    // Explicit `enabled = true` still works for third-party extensions.
    assert!(by_id("chatroom:explicit_on").enabled);

    // Even when `enabled = false` at cluster level, nodes still receive artifact metadata for pre-caching.
    let (_rev, _ics, artifacts) = store
        .resolve_node_startup_extensions(&NodeMutSpec::default())
        .unwrap();
    assert!(artifacts
        .iter()
        .any(|a| a.id.canonical_full() == "chatroom:chatroom"));

    // Consumer sessions (e.g., chatroom-server) can still opt in via SessionExtensionOverride.
    let merged_default = merge_extensions_for_activation(&exts, &[], &[], &[], &[]);
    let default_chat = merged_default
        .iter()
        .find(|e| e.id.canonical_full() == "chatroom:chatroom")
        .unwrap();
    assert!(!default_chat.enabled);

    let merged_chat_session = merge_extensions_for_activation(
        &exts,
        &[],
        &[],
        &[SessionExtensionOverride {
            id: CanonicalExtensionId::parse("chatroom:chatroom").unwrap(),
            enabled: Some(true),
            config_patch: Some(serde_json::json!({ "room_id": "room_1" })),
        }],
        &[],
    );
    let enabled_chat = merged_chat_session
        .iter()
        .find(|e| e.id.canonical_full() == "chatroom:chatroom")
        .expect("session override enables third-party extension");
    assert!(enabled_chat.enabled);
    assert_eq!(enabled_chat.config["mode"], "fixture");
    assert_eq!(enabled_chat.config["room_id"], "room_1");
}
