mod cluster;
mod ext_cmd;
mod node_session;
mod server_and_parallel;

#[cfg(test)]
mod tests;

use crate::args::{Cli, Commands};
use anyhow::Result;
use ragents_apiserver::{ApiServerExtensions, StaticTokenAuthnPlugin};
use ragents_client::RagentsClient;
use ragents_core::run_subprocess_worker;
use ragents_daemon::{expand_tilde, resolve_default_daemon_config_path, DaemonConfig};
use std::path::PathBuf;
use std::sync::Arc;

pub(super) async fn wait_for_shutdown_signal() -> Result<()> {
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

pub(super) fn load_optional_main_daemon_config(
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

pub(super) fn resolve_supervisor_socket(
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

pub(super) fn build_apiserver_extensions(auth_token: &Option<String>) -> ApiServerExtensions {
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
        cmd @ (Commands::Up { .. }
        | Commands::Apiserver { .. }
        | Commands::Daemon { .. }
        | Commands::Parallel { .. }) => {
            server_and_parallel::run_server_or_parallel_command(
                cmd,
                explicit_server,
                server_url,
                auth_token,
            )
            .await
        }
        Commands::Cluster { cmd } => cluster::run_cluster_command(&client, cmd).await,
        Commands::Ext { cmd } => ext_cmd::run_ext_command(&client, cmd).await,
        Commands::InternalCoreWorker {
            ipc_addr,
            ipc_token,
        } => {
            run_subprocess_worker(&ipc_addr, &ipc_token).await?;
            Ok(())
        }
        cmd => node_session::run_node_or_session_command(&client, cmd).await,
    }
}
