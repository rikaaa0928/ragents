use super::{
    build_apiserver_extensions, load_optional_main_daemon_config, resolve_supervisor_socket,
    wait_for_shutdown_signal,
};
use crate::args::{Commands, ParallelSubcommand};
use crate::helpers::{parse_kv_pairs, parse_taints, watch_activation_to_completion};
use anyhow::{anyhow, bail, Result};
use ragents_apiserver::{
    serve_tcp, ApiServerState, ApiserverConfig, ClusterModelCatalog, SqliteStore,
    DEFAULT_LEASE_TTL_MS,
};
use ragents_client::RagentsClient;
use ragents_daemon::{
    default_parallel_root, discover_parallel_profiles, expand_tilde, parse_workspace_dirs_csv,
    resolve_default_daemon_config_path, resolve_trusted_profile_dir, send_supervisor_request,
    AgentDaemon, DaemonConfig, ExecutorMode, ParallelRunState, SupervisorRequest,
};
use ragents_protocol::*;
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

pub(super) async fn run_server_or_parallel_command(
    command: Commands,
    explicit_server: Option<String>,
    server_url: String,
    auth_token: Option<String>,
) -> Result<()> {
    match command {
        Commands::Up {
            bind,
            db,
            node_id,
            apiserver_config,
            daemon_config,
            workdir,
            prompt,
            model,
            auto_discover_models,
            allowed_workspace_dirs,
        } => {
            let store = SqliteStore::open(&db)?;
            let exts = build_apiserver_extensions(&auth_token);
            let apiserver_cfg = match apiserver_config {
                Some(path) => ApiserverConfig::load_from_file(path)?,
                None => ApiserverConfig::load_from_env(),
            };
            let catalog = Arc::new(ClusterModelCatalog::from_config(apiserver_cfg));
            if let Err(err) = catalog.refresh(Some(&store)).await {
                eprintln!("[ragents up] initial cluster model discovery warning: {err}");
            }
            let state = ApiServerState::new_with_catalog(store, DEFAULT_LEASE_TTL_MS, catalog)
                .with_extensions(exts);
            if let Err(err) = state.seed_extensions_from_config().await {
                eprintln!("[ragents up] initial extension seeding warning: {err}");
            }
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
                            tolerations: vec![],
                            local_dev_extensions: vec![],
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
                    println!(
                        "Session {} enqueued initial message {:?}",
                        sess_id, created.initial_message_id
                    );
                }
                cancel.cancel();
            } else {
                wait_for_shutdown_signal().await?;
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
            if let Err(err) = state.seed_extensions_from_config().await {
                eprintln!("[ragents apiserver] initial extension seeding warning: {err}");
            }
            let cancel = CancellationToken::new();
            let listener = TcpListener::bind(&bind).await?;
            let addr = serve_tcp(listener, state, cancel.clone()).await?;
            println!("ragents-apiserver listening on http://{addr}");
            wait_for_shutdown_signal().await?;
            cancel.cancel();
            Ok(())
        }
        Commands::Daemon {
            config,
            node_id,
            auto_discover_models,
            allowed_workspace_dirs,
            labels,
            taints,
        } => {
            let mut d_cfg = match config {
                Some(path) => DaemonConfig::load_from_file(path)?,
                None => match resolve_default_daemon_config_path() {
                    Some(default_path) => {
                        eprintln!(
                            "[ragents-daemon] loading default config from {}",
                            default_path.display()
                        );
                        DaemonConfig::load_from_file(&default_path)?
                    }
                    None => {
                        let fallback_id = node_id.as_deref().unwrap_or("node_local");
                        DaemonConfig::default_cluster(NodeId::new(fallback_id), &server_url)
                    }
                },
            };
            if let Some(explicit_id) = node_id {
                d_cfg.node_id = NodeId::new(explicit_id);
            }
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
            if !labels.is_empty() {
                let extra_labels = parse_kv_pairs(&labels, "--label")?;
                d_cfg.labels.extend(extra_labels);
            }
            if !taints.is_empty() {
                let parsed_taints = parse_taints(&taints)?;
                for t in parsed_taints {
                    if !d_cfg.taints.contains(&t) {
                        d_cfg.taints.push(t);
                    }
                }
            }
            let cancel = CancellationToken::new();
            let daemon = AgentDaemon::new(d_cfg);
            daemon.start(cancel.clone()).await?;
            println!(
                "ragents-daemon '{}' connected to {}",
                daemon.config().node_id,
                daemon.config().server_url
            );
            wait_for_shutdown_signal().await?;
            cancel.cancel();
            Ok(())
        }
        Commands::Parallel { cmd } => match cmd {
            ParallelSubcommand::Init {
                profile,
                root,
                node_id,
                taints,
                workdirs,
                labels,
                model,
                config,
            } => {
                let trimmed_prof = profile.trim();
                if trimmed_prof.is_empty()
                    || trimmed_prof.contains('/')
                    || trimmed_prof.contains('\\')
                    || trimmed_prof == "."
                    || trimmed_prof == ".."
                {
                    bail!("invalid profile name '{profile}'");
                }

                let main_cfg_opt = load_optional_main_daemon_config(config)?;
                let target_root = if let Some(r) = root {
                    expand_tilde(&r)
                } else if let Some((_, ref main_cfg)) = main_cfg_opt {
                    main_cfg
                        .parallel
                        .effective_trusted_roots()
                        .into_iter()
                        .next()
                        .unwrap_or_else(default_parallel_root)
                } else {
                    default_parallel_root()
                };

                let profile_dir = target_root.join(trimmed_prof);
                let config_path = profile_dir.join("daemon.toml");
                if config_path.exists() {
                    bail!(
                        "parallel profile already exists at '{}'",
                        config_path.display()
                    );
                }

                let resolved_node_id = node_id.unwrap_or_else(|| match main_cfg_opt {
                    Some((_, ref cfg)) => format!("{}-{}", cfg.node_id, trimmed_prof),
                    None => format!("parallel-{}", trimmed_prof),
                });
                let parsed_taints = if taints.is_empty() {
                    vec![Taint::new(
                        "ragents.io/parallel",
                        Some(trimmed_prof.to_string()),
                        TaintEffect::NoSchedule,
                    )]
                } else {
                    parse_taints(&taints)?
                };
                let mut parsed_labels = parse_kv_pairs(&labels, "--label")?;
                parsed_labels
                    .entry("ragents.io/parallel-profile".to_string())
                    .or_insert_with(|| trimmed_prof.to_string());

                std::fs::create_dir_all(profile_dir.join("home"))?;
                std::fs::create_dir_all(profile_dir.join("tmp"))?;
                std::fs::create_dir_all(profile_dir.join("extensions"))?;
                let default_ws = profile_dir.join("workspaces");
                std::fs::create_dir_all(&default_ws)?;

                let mut allowed_ws = vec![default_ws];
                for w in workdirs {
                    allowed_ws.push(expand_tilde(&w));
                }

                let server_url_str = main_cfg_opt
                    .as_ref()
                    .map(|(_, c)| c.server_url.clone())
                    .unwrap_or_else(|| server_url.clone());

                let mut default_perms = PermissionPolicyLayer {
                    deny_on_ask: Some(true),
                    ..Default::default()
                };
                default_perms.file_read = Some(RuleSet {
                    allow: Some(vec![".".to_string()]),
                    deny: None,
                    default: Some(DefaultPermissionDecision::Deny),
                });
                default_perms.file_write = Some(RuleSet {
                    allow: Some(vec![".".to_string()]),
                    deny: None,
                    default: Some(DefaultPermissionDecision::Deny),
                });
                default_perms.command_work_dir = Some(RuleSet {
                    allow: Some(vec![".".to_string()]),
                    deny: None,
                    default: Some(DefaultPermissionDecision::Deny),
                });
                default_perms.http_hosts = Some(RuleSet {
                    allow: None,
                    deny: None,
                    default: Some(DefaultPermissionDecision::Deny),
                });

                let profile_cfg = DaemonConfig {
                    node_id: NodeId::new(resolved_node_id),
                    server_url: server_url_str,
                    auth_token: None,
                    executor_mode: ExecutorMode::Subprocess,
                    max_concurrent_runners: 2,
                    max_turns: None,
                    max_tool_calls_per_turn: ragents_daemon::DEFAULT_MAX_TOOL_CALLS_PER_TURN,
                    default_system_prompt: format!(
                        "You are an isolated parallel AI assistant (profile '{trimmed_prof}')."
                    ),
                    default_model: model,
                    temp_root_dir: profile_dir.join("tmp"),
                    extensions_dir: profile_dir.join("extensions"),
                    max_cached_extension_versions: 3,
                    allowed_workspace_dirs: allowed_ws,
                    labels: parsed_labels,
                    taints: parsed_taints,
                    auto_discover_models: true,
                    use_cluster_models: true,
                    models: BTreeMap::new(),
                    default_permissions: default_perms,
                    parallel: Default::default(),
                };

                let toml_text = toml::to_string_pretty(&profile_cfg)?;
                std::fs::write(&config_path, toml_text)?;
                println!("Initialized parallel profile '{trimmed_prof}':");
                println!("  config : {}", config_path.display());
                println!("  node_id: {}", profile_cfg.node_id);
                println!("  taints : {:?}", profile_cfg.taints);
                println!("  extdir : {}", profile_dir.join("extensions").display());
                if let Some((ref main_path, ref main_cfg)) = main_cfg_opt {
                    if !main_cfg.parallel.enabled {
                        println!(
                            "\nNote: main config '{}' does not have `[parallel] enabled = true` yet.",
                            main_path.display()
                        );
                    }
                }
                Ok(())
            }
            ParallelSubcommand::List { socket, config } => {
                let (sock, main_cfg_opt) = resolve_supervisor_socket(socket, config)?;
                match send_supervisor_request(&sock, &SupervisorRequest::List).await {
                    Ok(resp) => {
                        if !resp.ok {
                            bail!(resp.error.unwrap_or_else(|| "supervisor error".into()));
                        }
                        if resp.profiles.is_empty() {
                            println!(
                                "No parallel profiles found under trusted_roots {:?}.",
                                resp.trusted_roots
                            );
                        } else {
                            for p in resp.profiles {
                                let taints_str: Vec<String> =
                                    p.taints.iter().map(ToString::to_string).collect();
                                println!(
                                    "{}\tstate={:?}\tpid={}\tnode={}\ttaints=[{}]\tconfig={}",
                                    p.profile,
                                    p.state,
                                    p.pid
                                        .map(|x| x.to_string())
                                        .unwrap_or_else(|| "-".to_string()),
                                    p.node_id.as_ref().map(|n| n.as_str()).unwrap_or("-"),
                                    taints_str.join(","),
                                    p.config_path.display()
                                );
                            }
                        }
                    }
                    Err(err) => {
                        if let Some(ref main_cfg) = main_cfg_opt {
                            let discovered = discover_parallel_profiles(main_cfg);
                            eprintln!("[warning] supervisor offline ({err})");
                            for d in discovered {
                                let parsed = DaemonConfig::load_from_file_raw(&d.config_path).ok();
                                let nid = parsed
                                    .as_ref()
                                    .map(|c| c.node_id.to_string())
                                    .unwrap_or_else(|| "-".into());
                                let taints_str: Vec<String> = parsed
                                    .map(|c| c.taints.iter().map(ToString::to_string).collect())
                                    .unwrap_or_default();
                                println!(
                                    "{}\tstate={:?}\tnode={}\ttaints=[{}]\tconfig={}",
                                    d.profile,
                                    ParallelRunState::Stopped,
                                    nid,
                                    taints_str.join(","),
                                    d.config_path.display()
                                );
                            }
                        } else {
                            bail!(err);
                        }
                    }
                }
                Ok(())
            }
            ParallelSubcommand::Status { socket, config } => {
                let (sock, _) = resolve_supervisor_socket(socket, config)?;
                let resp = send_supervisor_request(&sock, &SupervisorRequest::Status)
                    .await
                    .map_err(|e| anyhow!(e))?;
                if !resp.ok {
                    bail!(resp.error.unwrap_or_else(|| "supervisor error".into()));
                }
                println!("{}", serde_json::to_string_pretty(&resp)?);
                Ok(())
            }
            ParallelSubcommand::Start {
                profile,
                socket,
                config,
            } => {
                let (sock, _) = resolve_supervisor_socket(socket, config)?;
                let resp = send_supervisor_request(&sock, &SupervisorRequest::Start { profile })
                    .await
                    .map_err(|e| anyhow!(e))?;
                if !resp.ok {
                    bail!(resp
                        .error
                        .unwrap_or_else(|| "failed to start profile".into()));
                }
                println!("{}", serde_json::to_string_pretty(&resp.profiles)?);
                Ok(())
            }
            ParallelSubcommand::Stop {
                profile,
                socket,
                config,
            } => {
                let (sock, _) = resolve_supervisor_socket(socket, config)?;
                let resp = send_supervisor_request(&sock, &SupervisorRequest::Stop { profile })
                    .await
                    .map_err(|e| anyhow!(e))?;
                if !resp.ok {
                    bail!(resp
                        .error
                        .unwrap_or_else(|| "failed to stop profile".into()));
                }
                println!("{}", serde_json::to_string_pretty(&resp.profiles)?);
                Ok(())
            }
            ParallelSubcommand::Logs {
                profile,
                tail,
                config,
            } => {
                let (_, main_cfg_opt) = resolve_supervisor_socket(None, config)?;
                let main_cfg = main_cfg_opt.ok_or_else(|| {
                    anyhow!(
                        "main daemon config not found (pass --config or configure ~/.config/ragents/daemon.toml)"
                    )
                })?;
                let (_, profile_dir) =
                    resolve_trusted_profile_dir(&main_cfg, &profile).map_err(|e| anyhow!(e))?;
                let log_path = profile_dir.join(".runtime/daemon.log");
                if !log_path.is_file() {
                    println!("No log file at '{}' yet.", log_path.display());
                    return Ok(());
                }
                let content = std::fs::read_to_string(&log_path)?;
                let lines: Vec<&str> = content.lines().collect();
                let start = lines.len().saturating_sub(tail);
                for line in &lines[start..] {
                    println!("{line}");
                }
                Ok(())
            }
        },
        _ => unreachable!(),
    }
}
