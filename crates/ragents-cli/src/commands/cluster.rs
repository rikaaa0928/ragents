use crate::args::ClusterSubcommand;
use crate::helpers::parse_kv_pairs;
use anyhow::{anyhow, Context, Result};
use ragents_client::RagentsClient;
use ragents_protocol::*;
use std::collections::BTreeMap;

pub(super) async fn run_cluster_command(
    client: &RagentsClient,
    cmd: ClusterSubcommand,
) -> Result<()> {
    match cmd {
        ClusterSubcommand::Get => {
            let cluster = client.get_cluster().await?;
            println!("{}", serde_json::to_string_pretty(&cluster)?);
            Ok(())
        }
        ClusterSubcommand::Patch {
            system_prompt,
            reset_system_prompt,
            default_model,
            reset_default_model,
            auto_discover_models,
            reset_auto_discover_models,
            models_json,
            reset_models,
            reset_repositories,
            reset_extensions,
            reset_interceptors,
            labels,
            annotations,
        } => {
            let mut mut_patch = ClusterMutSpecPatch::default();
            let mut has_mut = false;

            if reset_system_prompt {
                mut_patch.system_prompt = Some(None);
                has_mut = true;
            } else if let Some(prompt) = system_prompt {
                mut_patch.system_prompt = Some(Some(prompt));
                has_mut = true;
            }

            if reset_default_model {
                mut_patch.default_model = Some(None);
                has_mut = true;
            } else if let Some(model) = default_model {
                mut_patch.default_model = Some(Some(model));
                has_mut = true;
            }

            if reset_auto_discover_models {
                mut_patch.auto_discover_models = Some(None);
                has_mut = true;
            } else if let Some(auto) = auto_discover_models {
                mut_patch.auto_discover_models = Some(Some(auto));
                has_mut = true;
            }

            if reset_models {
                mut_patch.models = Some(None);
                has_mut = true;
            } else if let Some(raw_json) = models_json {
                let parsed: BTreeMap<String, ClusterModelMutSpec> =
                    serde_json::from_str(&raw_json).with_context(|| "invalid --models-json")?;
                mut_patch.models = Some(Some(parsed));
                has_mut = true;
            }

            if reset_repositories {
                mut_patch.repositories = Some(None);
                has_mut = true;
            }
            if reset_extensions {
                mut_patch.extensions = Some(None);
                has_mut = true;
            }
            if reset_interceptors {
                mut_patch.interceptors = Some(None);
                has_mut = true;
            }

            let meta_patch = if labels.is_empty() && annotations.is_empty() {
                None
            } else {
                Some(MetadataPatch {
                    labels: if labels.is_empty() {
                        None
                    } else {
                        Some(parse_kv_pairs(&labels, "--label")?)
                    },
                    annotations: if annotations.is_empty() {
                        None
                    } else {
                        Some(parse_kv_pairs(&annotations, "--annotation")?)
                    },
                })
            };

            if meta_patch.is_none() && !has_mut {
                return Err(anyhow!(
                    "no cluster patch fields provided; pass at least one flag"
                ));
            }

            let updated = client
                .patch_cluster(PatchClusterRequest {
                    metadata: meta_patch,
                    mut_spec: has_mut.then_some(mut_patch),
                })
                .await?;
            println!("{}", serde_json::to_string_pretty(&updated)?);
            Ok(())
        }
    }
}
