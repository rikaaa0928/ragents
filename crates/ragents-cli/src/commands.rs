use crate::args::{Cli, Commands, ModelSubcommand, NodeSubcommand, SessionSubcommand};
use crate::helpers::{
    build_scheduling_mode, parse_extension_specs, parse_session_sources,
    watch_activation_to_completion,
};
use anyhow::{anyhow, Result};
use futures::StreamExt;
use ragents_apiserver::{
    serve_tcp, ApiServerExtensions, ApiServerState, ApiserverConfig, ClusterModelCatalog,
    SqliteStore, StaticTokenAuthnPlugin, DEFAULT_LEASE_TTL_MS,
};
use ragents_client::RagentsClient;
use ragents_core::run_subprocess_worker;
use ragents_daemon::{parse_workspace_dirs_csv, AgentDaemon, DaemonConfig};
use ragents_protocol::*;
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

fn build_apiserver_extensions(auth_token: &Option<String>) -> ApiServerExtensions {
    let mut exts = ApiServerExtensions::new();
    if let Some(ref tok) = auth_token {
        if !tok.trim().is_empty() {
            exts.add_authn(Arc::new(StaticTokenAuthnPlugin::new(tok.clone())));
        }
    }
    exts
}

pub async fn run_cli(cli: Cli) -> Result<()> {
    let explicit_server = cli
        .server
        .or_else(|| std::env::var("RAGENTS_SERVER_URL").ok());
    let server_url = explicit_server
        .clone()
        .unwrap_or_else(|| "http://127.0.0.1:8080".to_string());
    let auth_token = cli
        .auth_token
        .or_else(|| std::env::var("RAGENTS_AUTH_TOKEN").ok());
    let client = RagentsClient::new(&server_url).with_auth_token(auth_token.clone());

    match cli.command {
        Commands::Up {
            bind,
            db,
            node_id,
            daemon_config,
            workdir,
            prompt,
            model,
            auto_discover_models,
            allowed_workspace_dirs,
        } => {
            let store = SqliteStore::open(&db)?;
            let exts = build_apiserver_extensions(&auth_token);
            let catalog = Arc::new(ClusterModelCatalog::from_env());
            if let Err(err) = catalog.refresh(Some(&store)).await {
                eprintln!("[ragents up] initial cluster model discovery warning: {err}");
            }
            let state = ApiServerState::new_with_catalog(store, DEFAULT_LEASE_TTL_MS, catalog)
                .with_extensions(exts);
            let cancel = CancellationToken::new();
            let listener = TcpListener::bind(&bind).await?;
            let addr = serve_tcp(listener, state, cancel.clone()).await?;
            let local_server_url = format!("http://{addr}");

            let mut d_cfg = match daemon_config {
                Some(path) => DaemonConfig::load_from_file(path)?,
                None => {
                    if std::env::var("RAGENTS_BASE_URL")
                        .ok()
                        .map(|s| !s.trim().is_empty())
                        .unwrap_or(false)
                    {
                        DaemonConfig::default_cluster(NodeId::new(&node_id), &local_server_url)
                    } else {
                        DaemonConfig::default_local(NodeId::new(&node_id), &local_server_url)
                    }
                }
            };
            d_cfg.server_url = local_server_url.clone();
            if d_cfg.auth_token.is_none() {
                d_cfg.auth_token = auth_token.clone();
            }
            if let Some(adm) = auto_discover_models {
                d_cfg.auto_discover_models = adm;
            }
            if let Some(ref raw_dirs) = allowed_workspace_dirs {
                d_cfg.allowed_workspace_dirs = parse_workspace_dirs_csv(raw_dirs);
            } else if let Some(ref w) = workdir {
                let abs_w = if w.is_absolute() {
                    w.clone()
                } else {
                    std::env::current_dir()?.join(w)
                };
                if !d_cfg.allowed_workspace_dirs.contains(&abs_w) {
                    d_cfg.allowed_workspace_dirs.push(abs_w);
                }
            }
            let registered_node_id = d_cfg.node_id.clone();

            let daemon = AgentDaemon::new(d_cfg);
            daemon.start(cancel.clone()).await?;

            println!(
                "ragents up: api-server listening at {local_server_url}, daemon '{}' registered",
                daemon.config().node_id
            );

            if let Some(prompt_text) = prompt {
                let up_client =
                    RagentsClient::new(&local_server_url).with_auth_token(auth_token.clone());
                let scheduling = match workdir {
                    Some(w) => {
                        let abs_w = if w.is_absolute() {
                            w
                        } else {
                            std::env::current_dir()?.join(w)
                        };
                        SchedulingMode::Pinned {
                            node_id: registered_node_id,
                            workspace_path: abs_w,
                        }
                    }
                    None => SchedulingMode::Floating {
                        node_selector: BTreeMap::new(),
                    },
                };
                let created = up_client
                    .create_session(CreateSessionRequest {
                        session_id: None,
                        labels: BTreeMap::new(),
                        spec: SessionSpec {
                            scheduling,
                            sources: vec![],
                            producer: None,
                            desired_phase: DesiredSessionPhase::Open,
                            system_prompt: None,
                            model: model.map(ModelRequestSpec::new),
                            extensions: vec![],
                            permissions: PermissionPolicyLayer::default(),
                            extra_tmp_dirs: vec![],
                        },
                        initial_message: Some(EnqueueSessionMessageRequest {
                            content: vec![openresponses_rust::MessageContent::InputText {
                                text: prompt_text,
                            }],
                            tool_policy: QueueToolPolicy::default(),
                            metadata: BTreeMap::new(),
                            model_override: None,
                        }),
                    })
                    .await?;
                let sess_id = SessionId::new(created.session.metadata.id);
                if let Some(act_id) = created.spawned_activation_id {
                    watch_activation_to_completion(&up_client, &sess_id, &act_id).await?;
                } else {
                    println!("Session {} enqueued initial message {:?}", sess_id, created.initial_message_id);
                }
                cancel.cancel();
            } else {
                tokio::signal::ctrl_c().await?;
                println!("Shutting down ragents up...");
                cancel.cancel();
            }
            Ok(())
        }
        Commands::Apiserver {
            bind,
            db,
            lease_ttl_ms,
            config,
        } => {
            let store = SqliteStore::open(&db)?;
            let exts = build_apiserver_extensions(&auth_token);
            let apiserver_cfg = match config {
                Some(path) => ApiserverConfig::load_from_file(path)?,
                None => ApiserverConfig::load_from_env(),
            };
            let catalog = Arc::new(ClusterModelCatalog::from_config(apiserver_cfg));
            if let Err(err) = catalog.refresh(Some(&store)).await {
                eprintln!("[ragents apiserver] initial cluster model discovery warning: {err}");
            }
            let state = ApiServerState::new_with_catalog(store, lease_ttl_ms, catalog)
                .with_extensions(exts);
            let cancel = CancellationToken::new();
            let listener = TcpListener::bind(&bind).await?;
            let addr = serve_tcp(listener, state, cancel.clone()).await?;
            println!("ragents-apiserver listening on http://{addr}");
            tokio::signal::ctrl_c().await?;
            cancel.cancel();
            Ok(())
        }
        Commands::Daemon {
            config,
            node_id,
            auto_discover_models,
            allowed_workspace_dirs,
        } => {
            let mut d_cfg = match config {
                Some(path) => DaemonConfig::load_from_file(path)?,
                None => DaemonConfig::default_cluster(NodeId::new(&node_id), &server_url),
            };
            if let Some(ref exp_srv) = explicit_server {
                d_cfg.server_url = exp_srv.clone();
            }
            if auth_token.is_some() {
                d_cfg.auth_token = auth_token;
            }
            if let Some(adm) = auto_discover_models {
                d_cfg.auto_discover_models = adm;
            }
            if let Some(ref raw_dirs) = allowed_workspace_dirs {
                d_cfg.allowed_workspace_dirs = parse_workspace_dirs_csv(raw_dirs);
            }
            let cancel = CancellationToken::new();
            let daemon = AgentDaemon::new(d_cfg);
            daemon.start(cancel.clone()).await?;
            println!(
                "ragents-daemon '{}' connected to {}",
                daemon.config().node_id,
                daemon.config().server_url
            );
            tokio::signal::ctrl_c().await?;
            cancel.cancel();
            Ok(())
        }
        Commands::Node { cmd } => match cmd {
            NodeSubcommand::List => {
                let nodes = client.list_nodes().await?;
                for n in nodes {
                    println!(
                        "{}\tphase={:?}\trunners={}/{}\tmodels={:?}",
                        n.metadata.id,
                        n.status.phase,
                        n.status.active_runners,
                        n.status.max_concurrent_runners,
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
                model,
                system_prompt,
                extensions,
                sources,
                prompt,
                wait,
            } => {
                let scheduling = build_scheduling_mode(node, workdir, floating)?;
                let parsed_exts = parse_extension_specs(&extensions)?;
                let parsed_sources = parse_session_sources(&sources)?;

                let created = client
                    .create_session(CreateSessionRequest {
                        session_id: id.map(SessionId::new),
                        labels: BTreeMap::new(),
                        spec: SessionSpec {
                            scheduling,
                            sources: parsed_sources,
                            producer: None,
                            desired_phase: DesiredSessionPhase::Open,
                            system_prompt,
                            model: model.map(ModelRequestSpec::new),
                            extensions: parsed_exts,
                            permissions: PermissionPolicyLayer::default(),
                            extra_tmp_dirs: vec![],
                        },
                        initial_message: prompt.map(|p| EnqueueSessionMessageRequest {
                            content: vec![openresponses_rust::MessageContent::InputText { text: p }],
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
                        watch_activation_to_completion(&client, &sess_id, &act_id).await?;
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
            } => {
                let updated = client
                    .patch_session(
                        &SessionId::new(&session_id),
                        PatchSessionSpecRequest {
                            desired_phase: phase.map(Into::into),
                            system_prompt,
                            model: model.map(ModelRequestSpec::new),
                            ..Default::default()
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
                let scheduling = build_scheduling_mode(node, workdir, floating)?;
                let parsed_exts = parse_extension_specs(&extensions)?;
                let created = client
                    .create_session(CreateSessionRequest {
                        session_id: None,
                        labels: BTreeMap::new(),
                        spec: SessionSpec {
                            scheduling,
                            sources: vec![],
                            producer: None,
                            desired_phase: DesiredSessionPhase::Open,
                            system_prompt,
                            model: model.map(ModelRequestSpec::new),
                            extensions: parsed_exts,
                            permissions: PermissionPolicyLayer::default(),
                            extra_tmp_dirs: vec![],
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
                (s_id, created.spawned_activation_id, created.initial_message_id)
            };

            match act_id {
                Some(a_id) => {
                    println!("session={sess_id} activation={a_id}");
                    if wait {
                        watch_activation_to_completion(&client, &sess_id, &a_id).await?;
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
                act.metadata.id, act.spec.desired_phase, act.status.phase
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
        Commands::InternalCoreWorker {
            ipc_addr,
            ipc_token,
        } => {
            run_subprocess_worker(&ipc_addr, &ipc_token).await?;
            Ok(())
        }
    }
}
