use crate::args::{
    Cli, Commands, ExtRepoSubcommand, ExtSubcommand, ModelSubcommand, NodeSubcommand,
    ParallelSubcommand, SessionSubcommand,
};
use crate::ext_scaffold::{
    build_and_publish_registry, init_extension_repo, parse_extension_kind, scaffold_new_extension,
    BuildRegistryOptions,
};
use crate::helpers::{
    build_scheduling_mode, parse_kv_pairs, parse_local_dev_extensions,
    parse_session_extension_overrides, parse_session_sources, parse_taints, parse_tolerations,
    watch_activation_to_completion,
};
use anyhow::{anyhow, bail, Context, Result};
use futures::StreamExt;
use ragents_apiserver::{
    serve_tcp, ApiServerExtensions, ApiServerState, ApiserverConfig, ClusterExtensionCatalog,
    ClusterModelCatalog, SqliteStore, StaticTokenAuthnPlugin, DEFAULT_LEASE_TTL_MS,
};
use ragents_client::RagentsClient;
use ragents_core::run_subprocess_worker;
use ragents_daemon::{
    default_parallel_root, discover_parallel_profiles, expand_tilde, parse_workspace_dirs_csv,
    resolve_default_daemon_config_path, resolve_trusted_profile_dir, send_supervisor_request,
    AgentDaemon, DaemonConfig, ExecutorMode, ParallelRunState, SupervisorRequest,
};
use ragents_protocol::*;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

async fn wait_for_shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            res = tokio::signal::ctrl_c() => { res?; }
            _ = sigterm.recv() => {}
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await?;
        Ok(())
    }
}

fn load_optional_main_daemon_config(
    config_path: Option<PathBuf>,
) -> Result<Option<(PathBuf, DaemonConfig)>> {
    if let Some(p) = config_path {
        let abs = expand_tilde(&p);
        let cfg = DaemonConfig::load_from_file(&abs)?;
        return Ok(Some((abs, cfg)));
    }
    if let Some(default_path) = resolve_default_daemon_config_path() {
        let cfg = DaemonConfig::load_from_file(&default_path)?;
        return Ok(Some((default_path, cfg)));
    }
    Ok(None)
}

fn resolve_supervisor_socket(
    explicit_socket: Option<PathBuf>,
    explicit_config: Option<PathBuf>,
) -> Result<(PathBuf, Option<DaemonConfig>)> {
    let loaded = load_optional_main_daemon_config(explicit_config)?;
    let main_cfg = loaded.map(|(_, c)| c);
    let socket = if let Some(s) = explicit_socket {
        expand_tilde(&s)
    } else if let Some(ref cfg) = main_cfg {
        cfg.parallel.effective_control_socket()
    } else {
        ragents_daemon::ParallelDaemonConfig::default().effective_control_socket()
    };
    Ok((socket, main_cfg))
}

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
                        n.metadata.labels,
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
                        let mut merged = existing_node.spec.taints;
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
                        PatchNodeSpecRequest {
                            taints: Some(new_taints),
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
        Commands::Ext { cmd } => run_ext_command(&client, cmd).await,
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
                dev_extensions,
                sources,
                prompt,
                wait,
            } => {
                let scheduling = build_scheduling_mode(node, workdir, floating, &node_selectors)?;
                let parsed_exts = parse_session_extension_overrides(&extensions)?;
                let parsed_devs = parse_local_dev_extensions(&dev_extensions)?;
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
                        labels: parsed_labels,
                        spec: SessionSpec {
                            scheduling,
                            sources: parsed_sources,
                            producer: None,
                            desired_phase: DesiredSessionPhase::Open,
                            system_prompt,
                            model: model.map(ModelRequestSpec::new),
                            extensions: parsed_exts,
                            permissions: perms,
                            extra_tmp_dirs: vec![],
                            tolerations: parsed_tols,
                            local_dev_extensions: parsed_devs,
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
                        let mut p = existing.spec.permissions;
                        p.deny_on_ask = Some(flag);
                        Some(p)
                    }
                    None => None,
                };
                let updated = client
                    .patch_session(
                        &sid,
                        PatchSessionSpecRequest {
                            desired_phase: phase.map(Into::into),
                            system_prompt,
                            model: model.map(ModelRequestSpec::new),
                            permissions: patched_perms,
                            tolerations: parsed_tols,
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
            node_selectors,
            tolerations,
            labels,
            deny_on_ask,
            model,
            system_prompt,
            extensions,
            dev_extensions,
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
                let parsed_devs = parse_local_dev_extensions(&dev_extensions)?;
                let parsed_tols = parse_tolerations(&tolerations)?;
                let parsed_labels = parse_kv_pairs(&labels, "--label")?;
                let mut perms = PermissionPolicyLayer::default();
                if deny_on_ask {
                    perms.deny_on_ask = Some(true);
                }
                let created = client
                    .create_session(CreateSessionRequest {
                        session_id: None,
                        labels: parsed_labels,
                        spec: SessionSpec {
                            scheduling,
                            sources: vec![],
                            producer: None,
                            desired_phase: DesiredSessionPhase::Open,
                            system_prompt,
                            model: model.map(ModelRequestSpec::new),
                            extensions: parsed_exts,
                            permissions: perms,
                            extra_tmp_dirs: vec![],
                            tolerations: parsed_tols,
                            local_dev_extensions: parsed_devs,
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

async fn run_ext_command(client: &RagentsClient, cmd: ExtSubcommand) -> Result<()> {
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
            only,
            version_override,
            skip_cargo,
        } => {
            let idx = build_and_publish_registry(&BuildRegistryOptions {
                extensions_root,
                out_dir: out_dir.clone(),
                base_url,
                relative_urls: !absolute_urls,
                only,
                version_override,
                skip_cargo,
            })?;
            println!(
                "Built static extension registry '{}' at {} ({} extension(s))",
                idx.repo.name,
                out_dir.display(),
                idx.extensions.len()
            );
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
            let resp = client
                .install_cluster_extension(&InstallClusterExtensionRequest {
                    id: parsed_id,
                    version_req: version,
                    wasm_url,
                    mirrors: vec![],
                    sha256,
                    version: exact_ver,
                    wit_version: None,
                    enabled: Some(!disabled),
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
        ExtSubcommand::Dev {
            node,
            session,
            specs,
            clear,
        } => {
            let parsed = if clear {
                Vec::new()
            } else {
                parse_local_dev_extensions(&specs)?
            };
            match (node, session) {
                (Some(node_id), None) => {
                    let updated = client
                        .patch_node(
                            &NodeId::new(&node_id),
                            PatchNodeSpecRequest {
                                local_dev_extensions: Some(parsed),
                                ..Default::default()
                            },
                        )
                        .await?;
                    println!("{}", serde_json::to_string_pretty(&updated)?);
                    Ok(())
                }
                (None, Some(sess_id)) => {
                    let updated = client
                        .patch_session(
                            &SessionId::new(&sess_id),
                            PatchSessionSpecRequest {
                                local_dev_extensions: Some(parsed),
                                ..Default::default()
                            },
                        )
                        .await?;
                    println!("{}", serde_json::to_string_pretty(&updated)?);
                    Ok(())
                }
                _ => bail!("specify exactly one of --node <node_id> or --session <session_id>"),
            }
        }
    }
}

async fn search_extensions_in_repos(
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

async fn fetch_repo_package_info(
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

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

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

        let found = search_extensions_in_repos(&repos, "", None).await.unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0]["id"], "shell");

        let shell_pkg = fetch_repo_package_info(&repos, "shell").await.unwrap();
        assert_eq!(shell_pkg.name, "shell");

        let blocked_err = fetch_repo_package_info(&repos, "authn").await.unwrap_err();
        assert!(blocked_err.to_string().contains("allow/deny filter"));
    }
}
