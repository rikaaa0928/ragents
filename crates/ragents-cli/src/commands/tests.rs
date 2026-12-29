use super::{ext_cmd, *};
use crate::args::{Cli, ExtRepoSubcommand, ExtSubcommand};
use clap::Parser;
use ragents_protocol::ExtensionRepoEntry;

#[test]
fn test_cli_ext_repo_add_allow_and_deny_flags() {
    let cli = Cli::try_parse_from([
        "ragents",
        "ext",
        "repo",
        "add",
        "default",
        "https://example.com/index.json",
        "--allow",
        "shell",
        "--allow",
        "file_*",
        "--deny",
        "authn",
    ])
    .unwrap();
    let Commands::Ext {
        cmd:
            ExtSubcommand::Repo {
                cmd:
                    ExtRepoSubcommand::Add {
                        name,
                        index_url,
                        disabled,
                        allow,
                        deny,
                    },
            },
    } = cli.command
    else {
        panic!("expected Ext Repo Add");
    };
    assert_eq!(name, "default");
    assert_eq!(index_url, "https://example.com/index.json");
    assert!(!disabled);
    assert_eq!(allow, vec!["shell", "file_*"]);
    assert_eq!(deny, vec!["authn"]);
}

#[tokio::test]
async fn test_cli_ext_search_and_info_honor_repo_allow_deny() {
    let tmp = tempfile::tempdir().unwrap();
    let pkg_dir = tmp.path().join("packages");
    std::fs::create_dir_all(&pkg_dir).unwrap();
    std::fs::write(
        pkg_dir.join("shell.json"),
        serde_json::json!({
            "name": "shell",
            "kind": "session_wasm",
            "latest": "0.1.0",
            "versions": {
                "0.1.0": {
                    "wasm_url": "blobs/shell-0.1.0.wasm",
                    "sha256": "a".repeat(64)
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        pkg_dir.join("authn.json"),
        serde_json::json!({
            "name": "authn",
            "kind": "session_wasm",
            "latest": "0.1.0",
            "versions": {
                "0.1.0": {
                    "wasm_url": "blobs/authn-0.1.0.wasm",
                    "sha256": "b".repeat(64)
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    let index_path = tmp.path().join("index.json");
    std::fs::write(
        &index_path,
        serde_json::json!({
            "schema_version": 1,
            "repo": { "name": "default" },
            "extensions": {
                "shell": {
                    "latest": "0.1.0",
                    "kind": "session_wasm",
                    "description": "Shell runner",
                    "package_path": "packages/shell.json"
                },
                "authn": {
                    "latest": "0.1.0",
                    "kind": "session_wasm",
                    "description": "Auth plugin",
                    "package_path": "packages/authn.json"
                }
            }
        })
        .to_string(),
    )
    .unwrap();

    let repos = vec![ExtensionRepoEntry {
        name: "default".to_string(),
        index_url: format!("file://{}", index_path.display()),
        enabled: true,
        allow: vec!["sh*".to_string(), "authn".to_string()],
        deny: vec!["authn".to_string()],
    }];

    let found = ext_cmd::search_extensions_in_repos(&repos, "", None)
        .await
        .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0]["id"], "shell");

    let shell_pkg = ext_cmd::fetch_repo_package_info(&repos, "shell")
        .await
        .unwrap();
    assert_eq!(shell_pkg.name, "shell");

    let blocked_err = ext_cmd::fetch_repo_package_info(&repos, "authn")
        .await
        .unwrap_err();
    assert!(blocked_err.to_string().contains("allow/deny filter"));
}

#[test]
fn test_cli_ext_build_release_hosting_flags() {
    let cli = Cli::try_parse_from([
        "ragents",
        "ext",
        "build",
        "--extensions-root",
        "./exts",
        "--out-dir",
        "./pages",
        "--base-url",
        "https://acme.github.io/exts",
        "--wasm-base-url",
        "https://github.com/acme/exts/releases/download/ext%2Fall-v0.1.0",
        "--artifacts-dir",
        "./release-assets",
        "--stage-only",
        "--prune-unreferenced-blobs",
    ])
    .unwrap();
    let Commands::Ext {
        cmd:
            ExtSubcommand::Build {
                base_url,
                absolute_urls,
                wasm_base_url,
                artifacts_dir,
                stage_only,
                copy_blobs,
                prune_unreferenced_blobs,
                ..
            },
    } = cli.command
    else {
        panic!("expected Ext Build");
    };
    assert_eq!(base_url, "https://acme.github.io/exts");
    assert!(!absolute_urls);
    assert_eq!(
        wasm_base_url.as_deref(),
        Some("https://github.com/acme/exts/releases/download/ext%2Fall-v0.1.0")
    );
    assert_eq!(
        artifacts_dir.as_deref(),
        Some(std::path::Path::new("./release-assets"))
    );
    assert!(stage_only);
    assert!(!copy_blobs);
    assert!(prune_unreferenced_blobs);
}

#[test]
fn test_cli_cluster_and_ext_reset_flags() {
    use crate::args::{ClusterSubcommand, Commands};

    let cli = Cli::try_parse_from([
        "ragents",
        "cluster",
        "patch",
        "--system-prompt",
        "Global v2",
        "--default-model",
        "gpt-5",
        "--auto-discover-models",
        "false",
        "--reset-extensions",
        "--label",
        "tier=prod",
    ])
    .expect("parse cluster patch");
    let Commands::Cluster {
        cmd:
            ClusterSubcommand::Patch {
                system_prompt,
                default_model,
                auto_discover_models,
                reset_extensions,
                labels,
                ..
            },
    } = cli.command
    else {
        panic!("expected Cluster Patch");
    };
    assert_eq!(system_prompt.as_deref(), Some("Global v2"));
    assert_eq!(default_model.as_deref(), Some("gpt-5"));
    assert_eq!(auto_discover_models, Some(false));
    assert!(reset_extensions);
    assert_eq!(labels, vec!["tier=prod"]);

    let reset_cli = Cli::try_parse_from(["ragents", "ext", "reset", "--interceptors"])
        .expect("parse ext reset");
    assert!(matches!(
        reset_cli.command,
        Commands::Ext {
            cmd: ExtSubcommand::Reset {
                extensions: false,
                repositories: false,
                interceptors: true,
            }
        }
    ));

    let install_default = Cli::try_parse_from(["ragents", "ext", "install", "thirdparty:foo"])
        .expect("parse ext install default");
    assert!(matches!(
        install_default.command,
        Commands::Ext {
            cmd: ExtSubcommand::Install {
                enabled: false,
                disabled: false,
                ..
            }
        }
    ));

    let install_enabled =
        Cli::try_parse_from(["ragents", "ext", "install", "thirdparty:foo", "--enabled"])
            .expect("parse ext install --enabled");
    assert!(matches!(
        install_enabled.command,
        Commands::Ext {
            cmd: ExtSubcommand::Install {
                enabled: true,
                disabled: false,
                ..
            }
        }
    ));
}
