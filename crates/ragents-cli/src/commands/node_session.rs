use crate::args::{Commands, ModelSubcommand, NodeSubcommand, SessionSubcommand};
use crate::helpers::{
    build_scheduling_mode, parse_kv_pairs, parse_session_extension_overrides,
    parse_session_sources, parse_taints, parse_tolerations, watch_activation_to_completion,
};
use anyhow::{anyhow, Result};
use futures::StreamExt;
use ragents_client::RagentsClient;
use ragents_protocol::*;
use std::collections::BTreeMap;

pub(super) async fn run_node_or_session_command(
    client: &RagentsClient,
    command: Commands,
) -> Result<()> {
    match command {
        Commands::Node { cmd } => match cmd {
            NodeSubcommand::List => {
                let nodes = client.list_nodes().await?;
                for n in nodes {
                    let taints_str: Vec<String> = n
                        .status
                        .effective_taints
                        .iter()
                        .map(ToString::to_string)
                        .collect();
                    println!(
                        "{}\tphase={:?}\trunners={}/{}\tlabels={:?}\ttaints=[{}]\tmodels={:?}",
                        n.metadata.id,
                        n.status.phase,
                        n.status.active_runners,
                        n.status.max_concurrent_runners,
                        n.status.effective_labels,
                        taints_str.join(","),
                        n.status.supported_models
                    );
                }
                Ok(())
            }
            NodeSubcommand::Get { node_id } => {
                let node = client
                    .get_node(&NodeId::new(&node_id))
                    .await?
                    .ok_or_else(|| anyhow!("Node '{node_id}' not found"))?;
                println!("{}", serde_json::to_string_pretty(&node)?);
                Ok(())
            }
            NodeSubcommand::Delete { node_id } => {
                let resp = client.delete_node(&NodeId::new(&node_id)).await?;
                println!("{}", serde_json::to_string_pretty(&resp)?);
                Ok(())
            }
            NodeSubcommand::Taint {
                node_id,
                taints,
                replace,
                clear,
                remove_keys,
            } => {
                let nid = NodeId::new(&node_id);
                let new_taints = if clear {
                    Vec::new()
                } else {
                    let parsed = parse_taints(&taints)?;
                    if replace {
                        parsed
                    } else {
                        let existing_node = client
                            .get_node(&nid)
                            .await?
                            .ok_or_else(|| anyhow!("Node '{node_id}' not found"))?;
                        let mut merged = existing_node.mut_spec.taints;
                        if !remove_keys.is_empty() {
                            merged.retain(|t| !remove_keys.iter().any(|k| k == &t.key));
                        }
                        for t in parsed {
                            if let Some(pos) = merged
                                .iter()
                                .position(|x| x.key == t.key && x.effect == t.effect)
                            {
                                merged[pos] = t;
                            } else {
                                merged.push(t);
                            }
                        }
                        merged
                    }
                };
                let updated = client
                    .patch_node(
                        &nid,
                        PatchNodeRequest {
                            mut_spec: Some(NodeMutSpecPatch {
                                taints: Some(new_taints),
                                ..Default::default()
                            }),
                            ..Default::default()
                        },
                    )
                    .await?;
                println!("{}", serde_json::to_string_pretty(&updated)?);
                Ok(())
            }
        },
        Commands::Model { cmd } => match cmd {
            ModelSubcommand::List => {
                let catalog = client.list_models().await?;
                println!("{}", serde_json::to_string_pretty(&catalog)?);
                Ok(())
            }
            ModelSubcommand::Refresh => {
                let catalog = client.refresh_models().await?;
                println!("{}", serde_json::to_string_pretty(&catalog)?);
                Ok(())
            }
        },
        Commands::Session { cmd } => match cmd {
            SessionSubcommand::Create {
                id,
                node,
                workdir,
                floating,
                node_selectors,
                tolerations,
                labels,
                deny_on_ask,
                model,
                system_prompt,
                extensions,
                sources,
                prompt,
                wait,
            } => {
                let scheduling = build_scheduling_mode(node, workdir, floating, &node_selectors)?;
                let parsed_exts = parse_session_extension_overrides(&extensions)?;
                let parsed_sources = parse_session_sources(&sources)?;
                let parsed_tols = parse_tolerations(&tolerations)?;
                let parsed_labels = parse_kv_pairs(&labels, "--label")?;
                let mut perms = PermissionPolicyLayer::default();
                if deny_on_ask {
                    perms.deny_on_ask = Some(true);
                }

                let created = client
                    .create_session(CreateSessionRequest {
                        session_id: id.map(SessionId::new),
                        metadata: CreateMetadata {
                            labels: parsed_labels,
                            ..Default::default()
                        },
                        spec: SessionSpec {
                            scheduling,
                            sources: parsed_sources,
                            producer: None,
                        },
                        mut_spec: SessionMutSpec {
                            desired_phase: DesiredSessionPhase::Open,
                            bound_node_id: None,
                            system_prompt,
                            model: model.map(ModelRequestSpec::new),
                            extensions: parsed_exts,
                            permissions: perms,
                            extra_tmp_dirs: vec![],
                            tolerations: parsed_tols,
                        },
                        initial_message: prompt.map(|p| EnqueueSessionMessageRequest {
                            content: vec![openresponses_rust::MessageContent::InputText {
                                text: p,
                            }],
                            tool_policy: QueueToolPolicy::default(),
                            metadata: BTreeMap::new(),
                            model_override: None,
                        }),
                    })
                    .await?;

                let sess_id = SessionId::new(created.session.metadata.id.clone());
                println!("Created session: {sess_id}");

                if let Some(act_id) = created.spawned_activation_id {
                    println!("Submitted initial activation: {act_id}");
                    if wait {
                        watch_activation_to_completion(client, &sess_id, &act_id).await?;
                    }
                } else if let Some(msg_id) = created.initial_message_id {
                    println!("Enqueued initial message id={msg_id}");
                }
                Ok(())
            }
            SessionSubcommand::List => {
                let sessions = client.list_sessions().await?;
                for s in sessions {
                    let mode = if s.spec.scheduling.is_pinned() {
                        "pinned"
                    } else {
                        "floating"
                    };
                    println!(
                        "{}\tmode={}\tphase={:?}\trole={:?}\tgen={}\tnode={}\titems={}",
                        s.metadata.id,
                        mode,
                        s.status.phase,
                        s.status.compaction.role,
                        s.status.compaction.generation,
                        s.status
                            .bound_node_id
                            .as_ref()
                            .map(|n| n.as_str())
                            .unwrap_or("-"),
                        s.status.effective_context_item_count
                    );
                }
                Ok(())
            }
            SessionSubcommand::Get { session_id } => {
                let session = client
                    .get_session(&SessionId::new(&session_id))
                    .await?
                    .ok_or_else(|| anyhow!("Session '{session_id}' not found"))?;
                println!("{}", serde_json::to_string_pretty(&session)?);
                Ok(())
            }
            SessionSubcommand::Context { session_id } => {
                let ctx = client
                    .get_session_context(&SessionId::new(&session_id))
                    .await?;
                println!("{}", serde_json::to_string_pretty(&ctx)?);
                Ok(())
            }
            SessionSubcommand::Patch {
                session_id,
                model,
                system_prompt,
                phase,
                tolerations,
                clear_tolerations,
                deny_on_ask,
            } => {
                let sid = SessionId::new(&session_id);
                let parsed_tols = if clear_tolerations {
                    Some(Vec::new())
                } else if !tolerations.is_empty() {
                    Some(parse_tolerations(&tolerations)?)
                } else {
                    None
                };
                let patched_perms = match deny_on_ask {
                    Some(flag) => {
                        let existing = client
                            .get_session(&sid)
                            .await?
                            .ok_or_else(|| anyhow!("Session '{session_id}' not found"))?;
                        let mut p = existing.mut_spec.permissions;
                        p.deny_on_ask = Some(flag);
                        Some(p)
                    }
                    None => None,
                };
                let updated = client
                    .patch_session(
                        &sid,
                        PatchSessionRequest {
                            metadata: None,
                            mut_spec: Some(SessionMutSpecPatch {
                                desired_phase: phase.map(Into::into),
                                system_prompt: system_prompt.map(Some),
                                model: model.map(|m| Some(ModelRequestSpec::new(m))),
                                permissions: patched_perms,
                                tolerations: parsed_tols,
                                ..Default::default()
                            }),
                        },
                    )
                    .await?;
                println!("{}", serde_json::to_string_pretty(&updated)?);
                Ok(())
            }
        },
        Commands::Run {
            session,
            node,
            workdir,
            floating,
            node_selectors,
            tolerations,
            labels,
            deny_on_ask,
            model,
            system_prompt,
            extensions,
            wait,
            prompt,
        } => {
            let (sess_id, act_id, msg_id) = if let Some(existing_sess_id) = session {
                let s_id = SessionId::new(existing_sess_id);
                let resp = client
                    .enqueue_session_message(
                        &s_id,
                        QueueKind::Pending,
                        EnqueueSessionMessageRequest {
                            content: vec![openresponses_rust::MessageContent::InputText {
                                text: prompt,
                            }],
                            tool_policy: QueueToolPolicy::default(),
                            metadata: BTreeMap::new(),
                            model_override: model.map(ModelRequestSpec::new),
                        },
                    )
                    .await?;
                (
                    resp.target_session_id,
                    resp.spawned_activation_id,
                    Some(resp.message.id),
                )
            } else {
                let scheduling = build_scheduling_mode(node, workdir, floating, &node_selectors)?;
                let parsed_exts = parse_session_extension_overrides(&extensions)?;
                let parsed_tols = parse_tolerations(&tolerations)?;
                let parsed_labels = parse_kv_pairs(&labels, "--label")?;
                let mut perms = PermissionPolicyLayer::default();
                if deny_on_ask {
                    perms.deny_on_ask = Some(true);
                }
                let created = client
                    .create_session(CreateSessionRequest {
                        session_id: None,
                        metadata: CreateMetadata {
                            labels: parsed_labels,
                            ..Default::default()
                        },
                        spec: SessionSpec {
                            scheduling,
                            sources: vec![],
                            producer: None,
                        },
                        mut_spec: SessionMutSpec {
                            desired_phase: DesiredSessionPhase::Open,
                            bound_node_id: None,
                            system_prompt,
                            model: model.map(ModelRequestSpec::new),
                            extensions: parsed_exts,
                            permissions: perms,
                            extra_tmp_dirs: vec![],
                            tolerations: parsed_tols,
                        },
                        initial_message: Some(EnqueueSessionMessageRequest {
                            content: vec![openresponses_rust::MessageContent::InputText {
                                text: prompt,
                            }],
                            tool_policy: QueueToolPolicy::default(),
                            metadata: BTreeMap::new(),
                            model_override: None,
                        }),
                    })
                    .await?;
                let s_id = SessionId::new(created.session.metadata.id);
                (
                    s_id,
                    created.spawned_activation_id,
                    created.initial_message_id,
                )
            };

            match act_id {
                Some(a_id) => {
                    println!("session={sess_id} activation={a_id}");
                    if wait {
                        watch_activation_to_completion(client, &sess_id, &a_id).await?;
                    }
                }
                None => {
                    println!(
                        "session={sess_id} queued_message_id={}",
                        msg_id.unwrap_or_default()
                    );
                }
            }
            Ok(())
        }
        Commands::Steer {
            session_id,
            messages,
        } => {
            let sess_id = SessionId::new(&session_id);
            let blocks = messages
                .into_iter()
                .map(|text| openresponses_rust::MessageContent::InputText { text })
                .collect();
            let resp = client
                .enqueue_session_message(
                    &sess_id,
                    QueueKind::Realtime,
                    EnqueueSessionMessageRequest {
                        content: blocks,
                        tool_policy: QueueToolPolicy::default(),
                        metadata: BTreeMap::new(),
                        model_override: None,
                    },
                )
                .await?;
            let effective_sid = resp.target_session_id;
            if let Some(ref act_id) = resp.spawned_activation_id {
                println!(
                    "Enqueued real-time message block(s) into idle session {} and automatically spawned activation {} (realtime queued: {}, pending queued: {})",
                    effective_sid, act_id, resp.realtime_count, resp.pending_count
                );
            } else {
                println!(
                    "Enqueued real-time message block(s) into session {} (realtime queued: {}, pending queued: {})",
                    effective_sid, resp.realtime_count, resp.pending_count
                );
            }
            Ok(())
        }
        Commands::Cancel { activation_id } => {
            let act = client
                .cancel_activation(&ActivationId::new(&activation_id))
                .await?;
            println!(
                "Activation {} desired_phase={:?} status.phase={:?}",
                act.metadata.id, act.mut_spec.desired_phase, act.status.phase
            );
            Ok(())
        }
        Commands::Approve {
            activation_id,
            request_id,
            decision,
            path,
            message,
        } => {
            let act = client
                .respond_permission_with_options(
                    &ActivationId::new(&activation_id),
                    PermissionRequestId::new(&request_id),
                    decision.into(),
                    path.clone(),
                    message.clone(),
                )
                .await?;
            println!(
                "Activation {} permission {} resolved (decision={:?}, override_path={:?}, message={:?}), status.phase={:?}",
                act.metadata.id, request_id, decision, path, message, act.status.phase
            );
            Ok(())
        }
        Commands::Watch { session, after_rv } => {
            let sess_id = session.map(SessionId::new);
            let mut stream = client.watch_events(sess_id.as_ref(), after_rv).await?;
            while let Some(ev) = stream.next().await {
                let env = ev?;
                println!("{}", serde_json::to_string(&env)?);
            }
            Ok(())
        }
        _ => unreachable!(),
    }
}
