use crate::args::{ExtRepoSubcommand, ExtSubcommand};
use crate::ext_scaffold::{
    build_and_publish_registry, init_extension_repo, parse_extension_kind, scaffold_new_extension,
    BuildRegistryOptions,
};
use crate::helpers::parse_local_dev_extensions;
use anyhow::{anyhow, bail, Context, Result};
use ragents_apiserver::ClusterExtensionCatalog;
use ragents_client::RagentsClient;
use ragents_protocol::*;

pub(super) async fn run_ext_command(client: &RagentsClient, cmd: ExtSubcommand) -> Result<()> {
    match cmd {
        ExtSubcommand::Repo { cmd } => match cmd {
            ExtRepoSubcommand::Init {
                dir,
                name,
                description,
                homepage,
                force,
            } => {
                let path = init_extension_repo(&dir, &name, &description, homepage, force)?;
                println!("Initialized extension repository at {}", path.display());
                Ok(())
            }
            ExtRepoSubcommand::Add {
                name,
                index_url,
                disabled,
                allow,
                deny,
            } => {
                let repos = client
                    .upsert_extension_repo(&UpsertExtensionRepoRequest {
                        name,
                        index_url,
                        enabled: !disabled,
                        allow,
                        deny,
                    })
                    .await?;
                println!("{}", serde_json::to_string_pretty(&repos)?);
                Ok(())
            }
            ExtRepoSubcommand::List => {
                let repos = client.list_extension_repos().await?;
                println!("{}", serde_json::to_string_pretty(&repos)?);
                Ok(())
            }
            ExtRepoSubcommand::Rename { old_name, new_name } => {
                let repos = client.rename_extension_repo(&old_name, &new_name).await?;
                println!("{}", serde_json::to_string_pretty(&repos)?);
                Ok(())
            }
            ExtRepoSubcommand::Remove { name } => {
                let resp = client.delete_extension_repo(&name).await?;
                println!("{}", serde_json::to_string_pretty(&resp)?);
                Ok(())
            }
            ExtRepoSubcommand::ImportCollection { source, replace } => {
                let cat = ClusterExtensionCatalog::new();
                let coll = cat
                    .fetch_collection(&source)
                    .await
                    .map_err(|e| anyhow!(e))?;
                let repos = client
                    .import_repo_collection(&ImportRepoCollectionRequest {
                        collection_url: None,
                        collection: Some(coll),
                        replace,
                    })
                    .await?;
                println!("{}", serde_json::to_string_pretty(&repos)?);
                Ok(())
            }
        },
        ExtSubcommand::Search { query, repo } => {
            let repos = client.list_extension_repos().await?;
            let results = search_extensions_in_repos(&repos, &query, repo.as_deref()).await?;
            println!("{}", serde_json::to_string_pretty(&results)?);
            Ok(())
        }
        ExtSubcommand::Info { id } => {
            let repos = client.list_extension_repos().await?;
            let pkg = fetch_repo_package_info(&repos, &id).await?;
            println!("{}", serde_json::to_string_pretty(&pkg)?);
            Ok(())
        }
        ExtSubcommand::New {
            name,
            dir,
            kind,
            version,
            description,
        } => {
            let parsed_kind = parse_extension_kind(&kind)?;
            let ext_dir = scaffold_new_extension(&dir, &name, parsed_kind, &version, &description)?;
            println!(
                "Scaffolded {:?} extension '{}' at {}",
                parsed_kind,
                name,
                ext_dir.display()
            );
            Ok(())
        }
        ExtSubcommand::Build {
            extensions_root,
            out_dir,
            base_url,
            absolute_urls,
            wasm_base_url,
            artifacts_dir,
            stage_only,
            copy_blobs,
            prune_unreferenced_blobs,
            only,
            version_override,
            skip_cargo,
        } => {
            let has_wasm_base = wasm_base_url
                .as_deref()
                .map(str::trim)
                .is_some_and(|s| !s.is_empty());
            if absolute_urls && has_wasm_base {
                bail!("--absolute-urls cannot be combined with --wasm-base-url");
            }
            if absolute_urls && base_url.trim().is_empty() {
                bail!("--absolute-urls requires --base-url");
            }
            let idx = build_and_publish_registry(&BuildRegistryOptions {
                extensions_root,
                out_dir: out_dir.clone(),
                base_url,
                relative_urls: !absolute_urls && !has_wasm_base,
                wasm_base_url,
                artifacts_dir: artifacts_dir.clone(),
                stage_only,
                copy_blobs,
                prune_unreferenced_blobs,
                only,
                version_override,
                skip_cargo,
            })?;
            if stage_only {
                let target = artifacts_dir.unwrap_or_else(|| out_dir.clone());
                println!(
                    "Staged {} extension artifact(s) for '{}' into {}",
                    idx.extensions.len(),
                    idx.repo.name,
                    target.display()
                );
            } else {
                println!(
                    "Built static extension registry '{}' at {} ({} extension(s))",
                    idx.repo.name,
                    out_dir.display(),
                    idx.extensions.len()
                );
            }
            Ok(())
        }
        ExtSubcommand::Install {
            id,
            version,
            wasm_url,
            sha256,
            config,
            allowed_dirs,
            filter_env,
            enabled,
            disabled,
        } => {
            let parsed_id = CanonicalExtensionId::parse(&id).map_err(|e| anyhow!(e))?;
            let parsed_cfg = match config {
                Some(ref raw) => Some(
                    serde_json::from_str::<serde_json::Value>(raw)
                        .with_context(|| "invalid JSON passed to --config")?,
                ),
                None => None,
            };
            let exact_ver = version.as_deref().and_then(|s| SemVer::parse(s).ok());
            let enabled_opt = if enabled {
                Some(true)
            } else if disabled {
                Some(false)
            } else {
                None
            };
            let resp = client
                .install_cluster_extension(&InstallClusterExtensionRequest {
                    id: parsed_id,
                    version_req: version,
                    wasm_url,
                    mirrors: vec![],
                    sha256,
                    version: exact_ver,
                    wit_version: None,
                    enabled: enabled_opt,
                    config: parsed_cfg,
                    allowed_dirs: if allowed_dirs.is_empty() {
                        None
                    } else {
                        Some(allowed_dirs)
                    },
                    filter_env: if filter_env.is_empty() {
                        None
                    } else {
                        Some(filter_env)
                    },
                })
                .await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
            Ok(())
        }
        ExtSubcommand::Upgrade {
            id,
            allow_major,
            to_latest,
        } => {
            let parsed_id = id
                .as_deref()
                .map(CanonicalExtensionId::parse)
                .transpose()
                .map_err(|e| anyhow!(e))?;
            let resp = client
                .upgrade_cluster_extensions(&UpgradeClusterExtensionRequest {
                    id: parsed_id,
                    allow_major,
                    to_latest,
                })
                .await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
            Ok(())
        }
        ExtSubcommand::List => {
            let snap = client.get_cluster_extensions().await?;
            let nodes = client.list_nodes().await?;
            let node_statuses: Vec<serde_json::Value> = nodes
                .into_iter()
                .map(|n| {
                    serde_json::json!({
                        "node_id": n.metadata.id,
                        "phase": n.status.phase,
                        "installed_extensions": n.status.installed_extensions,
                    })
                })
                .collect();
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({
                    "cluster": snap,
                    "nodes": node_statuses,
                }))?
            );
            Ok(())
        }
        ExtSubcommand::Remove { id } => {
            let parsed_id = CanonicalExtensionId::parse(&id).map_err(|e| anyhow!(e))?;
            let resp = client.delete_cluster_extension(&parsed_id).await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
            Ok(())
        }
        ExtSubcommand::Enable { id } => {
            let parsed_id = CanonicalExtensionId::parse(&id).map_err(|e| anyhow!(e))?;
            let updated = client
                .patch_cluster_extension(
                    &parsed_id,
                    &PatchClusterExtensionRequest {
                        enabled: Some(true),
                        ..Default::default()
                    },
                )
                .await?;
            println!("{}", serde_json::to_string_pretty(&updated)?);
            Ok(())
        }
        ExtSubcommand::Disable { id } => {
            let parsed_id = CanonicalExtensionId::parse(&id).map_err(|e| anyhow!(e))?;
            let updated = client
                .patch_cluster_extension(
                    &parsed_id,
                    &PatchClusterExtensionRequest {
                        enabled: Some(false),
                        ..Default::default()
                    },
                )
                .await?;
            println!("{}", serde_json::to_string_pretty(&updated)?);
            Ok(())
        }
        ExtSubcommand::Config { id, json_patch } => {
            let parsed_id = CanonicalExtensionId::parse(&id).map_err(|e| anyhow!(e))?;
            let patch_val = serde_json::from_str::<serde_json::Value>(&json_patch)
                .with_context(|| "invalid JSON patch")?;
            let updated = client
                .patch_cluster_extension(
                    &parsed_id,
                    &PatchClusterExtensionRequest {
                        config_patch: Some(patch_val),
                        ..Default::default()
                    },
                )
                .await?;
            println!("{}", serde_json::to_string_pretty(&updated)?);
            Ok(())
        }
        ExtSubcommand::Dev { node, specs, clear } => {
            let parsed = if clear {
                Vec::new()
            } else {
                parse_local_dev_extensions(&specs)?
            };
            let updated = client
                .patch_node(
                    &NodeId::new(&node),
                    PatchNodeRequest {
                        mut_spec: Some(NodeMutSpecPatch {
                            local_dev_extensions: Some(parsed),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                )
                .await?;
            println!("{}", serde_json::to_string_pretty(&updated)?);
            Ok(())
        }
        ExtSubcommand::Reset {
            extensions,
            repositories,
            interceptors,
        } => {
            let reset_all = !extensions && !repositories && !interceptors;
            let updated = client
                .patch_cluster(PatchClusterRequest {
                    metadata: None,
                    mut_spec: Some(ClusterMutSpecPatch {
                        extensions: (reset_all || extensions).then_some(None),
                        repositories: (reset_all || repositories).then_some(None),
                        interceptors: (reset_all || interceptors).then_some(None),
                        ..Default::default()
                    }),
                })
                .await?;
            println!("{}", serde_json::to_string_pretty(&updated)?);
            Ok(())
        }
    }
}

pub(super) async fn search_extensions_in_repos(
    repos: &[ExtensionRepoEntry],
    query: &str,
    target_repo: Option<&str>,
) -> Result<Vec<serde_json::Value>> {
    let cat = ClusterExtensionCatalog::new();
    let q = query.trim().to_ascii_lowercase();
    let mut results = Vec::new();
    for r in repos {
        if !r.enabled {
            continue;
        }
        if let Some(repo_name) = target_repo {
            if r.name != repo_name {
                continue;
            }
        }
        let index = cat
            .fetch_index(&r.index_url)
            .await
            .map_err(|e| anyhow!(e))?;
        for (name, summary) in index.extensions {
            if !r.allows_extension(&name) {
                continue;
            }
            if !q.is_empty()
                && !name.to_ascii_lowercase().contains(&q)
                && !summary.description.to_ascii_lowercase().contains(&q)
            {
                continue;
            }
            let id = CanonicalExtensionId {
                repo: r.name.clone(),
                name: name.clone(),
            };
            results.push(serde_json::json!({
                "id": id.display_name(),
                "canonical_id": id.canonical_full(),
                "kind": summary.kind,
                "latest": summary.latest,
                "description": summary.description,
            }));
        }
    }
    Ok(results)
}

pub(super) async fn fetch_repo_package_info(
    repos: &[ExtensionRepoEntry],
    id: &str,
) -> Result<RegistryPackageJson> {
    let parsed_id = CanonicalExtensionId::parse(id).map_err(|e| anyhow!(e))?;
    let repo_entry = repos
        .iter()
        .find(|r| r.name == parsed_id.repo)
        .ok_or_else(|| anyhow!("repository '{}' is not configured", parsed_id.repo))?;
    if !repo_entry.allows_extension(&parsed_id.name) {
        anyhow::bail!(
            "extension '{}' is excluded by repository '{}' allow/deny filter",
            parsed_id,
            repo_entry.name
        );
    }
    let cat = ClusterExtensionCatalog::new();
    let idx = cat
        .fetch_index(&repo_entry.index_url)
        .await
        .map_err(|e| anyhow!(e))?;
    let summary = idx.extensions.get(&parsed_id.name).ok_or_else(|| {
        anyhow!(
            "extension '{}' not found in repo '{}'",
            parsed_id.name,
            repo_entry.name
        )
    })?;
    cat.fetch_package(&repo_entry.index_url, &summary.package_path)
        .await
        .map_err(|e| anyhow!(e))
}
