use super::{
    discover_parallel_profiles, prepare_effective_profile_config, resolve_trusted_profile_dir,
    ParallelProfileStatus, ParallelRunState, SupervisorRequest, SupervisorResponse,
};
use crate::config::DaemonConfig;
use chrono::{DateTime, Utc};
use ragents_protocol::{NodeId, Taint};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

struct ManagedChildEntry {
    profile: String,
    profile_dir: PathBuf,
    config_path: PathBuf,
    effective_config_path: PathBuf,
    log_path: PathBuf,
    node_id: NodeId,
    taints: Vec<Taint>,
    state: ParallelRunState,
    pid: Option<u32>,
    started_at: Option<DateTime<Utc>>,
    exited_at: Option<DateTime<Utc>>,
    last_exit_code: Option<i32>,
    last_error: Option<String>,
    child: Option<tokio::process::Child>,
}

impl ManagedChildEntry {
    fn to_status(&self) -> ParallelProfileStatus {
        ParallelProfileStatus {
            profile: self.profile.clone(),
            profile_dir: self.profile_dir.clone(),
            config_path: self.config_path.clone(),
            node_id: Some(self.node_id.clone()),
            taints: self.taints.clone(),
            state: self.state,
            pid: self.pid,
            started_at: self.started_at,
            exited_at: self.exited_at,
            last_exit_code: self.last_exit_code,
            log_path: Some(self.log_path.clone()),
            last_error: self.last_error.clone(),
        }
    }
}

#[derive(Clone)]
pub struct ParallelSupervisor {
    main_cfg: Arc<DaemonConfig>,
    daemon_binary: PathBuf,
    control_socket: PathBuf,
    children: Arc<Mutex<HashMap<PathBuf, ManagedChildEntry>>>,
}

impl ParallelSupervisor {
    pub fn resolve_default_daemon_binary() -> Result<PathBuf, std::io::Error> {
        let exe = std::env::current_exe()?;
        let stem = exe.file_stem().and_then(|s| s.to_str()).unwrap_or("");
        if stem == "ragents" {
            return Ok(exe);
        }
        if let Some(parent) = exe.parent() {
            for candidate in [
                parent.join("ragents"),
                parent
                    .parent()
                    .map(|p| p.join("ragents"))
                    .unwrap_or_else(|| PathBuf::from("ragents")),
            ] {
                if candidate.is_file() {
                    return Ok(candidate);
                }
            }
        }
        Ok(exe)
    }

    pub async fn start(
        main_cfg: DaemonConfig,
        shutdown: CancellationToken,
    ) -> Result<Self, String> {
        let daemon_bin = Self::resolve_default_daemon_binary()
            .map_err(|e| format!("failed to resolve ragents binary: {e}"))?;
        Self::start_with_binary(main_cfg, daemon_bin, shutdown).await
    }

    pub async fn start_with_binary(
        main_cfg: DaemonConfig,
        daemon_binary: PathBuf,
        shutdown: CancellationToken,
    ) -> Result<Self, String> {
        let control_socket = main_cfg.parallel.effective_control_socket();
        let sup = Self {
            main_cfg: Arc::new(main_cfg),
            daemon_binary,
            control_socket: control_socket.clone(),
            children: Arc::new(Mutex::new(HashMap::new())),
        };

        #[cfg(unix)]
        {
            if let Some(parent) = control_socket.parent() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    format!(
                        "failed to create parallel supervisor socket directory '{}': {e}",
                        parent.display()
                    )
                })?;
            }
            let _ = std::fs::remove_file(&control_socket);
            let listener = tokio::net::UnixListener::bind(&control_socket).map_err(|e| {
                format!(
                    "failed to bind parallel supervisor control socket '{}': {e}",
                    control_socket.display()
                )
            })?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(
                    &control_socket,
                    std::fs::Permissions::from_mode(0o600),
                );
            }

            let sup_for_accept = sup.clone();
            let shutdown_for_accept = shutdown.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = shutdown_for_accept.cancelled() => break,
                        res = listener.accept() => {
                            match res {
                                Ok((stream, _)) => {
                                    let sup_req = sup_for_accept.clone();
                                    tokio::spawn(async move {
                                        handle_uds_connection(sup_req, stream).await;
                                    });
                                }
                                Err(err) => {
                                    eprintln!("[ragents-daemon] parallel supervisor accept error: {err}");
                                    break;
                                }
                            }
                        }
                    }
                }
                sup_for_accept.shutdown_all().await;
                let _ = std::fs::remove_file(&sup_for_accept.control_socket);
            });
        }

        for prof in &sup.main_cfg.parallel.autostart_profiles.clone() {
            if let Err(err) = sup.start_profile(prof).await {
                eprintln!("[ragents-daemon] failed to autostart parallel profile '{prof}': {err}");
            }
        }

        Ok(sup)
    }

    pub fn control_socket(&self) -> &Path {
        &self.control_socket
    }

    pub async fn status(&self) -> SupervisorResponse {
        let profiles = self.collect_profiles_status().await;
        SupervisorResponse {
            ok: true,
            error: None,
            main_node_id: Some(self.main_cfg.node_id.to_string()),
            control_socket: Some(self.control_socket.clone()),
            trusted_roots: self.main_cfg.parallel.effective_trusted_roots(),
            max_daemons: self.main_cfg.parallel.max_daemons,
            profiles,
        }
    }

    async fn refresh_child_exits_locked(guard: &mut HashMap<PathBuf, ManagedChildEntry>) {
        for entry in guard.values_mut() {
            if entry.state == ParallelRunState::Running {
                if let Some(ref mut child) = entry.child {
                    match child.try_wait() {
                        Ok(Some(status)) => {
                            entry.state = ParallelRunState::Exited;
                            entry.exited_at = Some(Utc::now());
                            entry.last_exit_code = status.code();
                            entry.pid = None;
                            entry.child = None;
                            let _ = std::fs::remove_file(&entry.effective_config_path);
                        }
                        Ok(None) => {}
                        Err(err) => {
                            entry.state = ParallelRunState::Exited;
                            entry.exited_at = Some(Utc::now());
                            entry.last_error = Some(err.to_string());
                            entry.pid = None;
                            entry.child = None;
                            let _ = std::fs::remove_file(&entry.effective_config_path);
                        }
                    }
                }
            }
        }
    }

    pub async fn collect_profiles_status(&self) -> Vec<ParallelProfileStatus> {
        let discovered = discover_parallel_profiles(&self.main_cfg);
        let mut guard = self.children.lock().await;
        Self::refresh_child_exits_locked(&mut guard).await;

        let mut list = Vec::new();
        let mut seen = std::collections::HashSet::new();

        for disc in discovered {
            seen.insert(disc.profile_dir.clone());
            if let Some(entry) = guard.get(&disc.profile_dir) {
                list.push(entry.to_status());
            } else {
                let parsed = DaemonConfig::load_from_file_raw(&disc.config_path).ok();
                list.push(ParallelProfileStatus {
                    profile: disc.profile,
                    profile_dir: disc.profile_dir.clone(),
                    config_path: disc.config_path,
                    node_id: parsed.as_ref().map(|c| c.node_id.clone()),
                    taints: parsed.map(|c| c.taints).unwrap_or_default(),
                    state: ParallelRunState::Stopped,
                    pid: None,
                    started_at: None,
                    exited_at: None,
                    last_exit_code: None,
                    log_path: Some(disc.profile_dir.join(".runtime/daemon.log")),
                    last_error: None,
                });
            }
        }

        for (dir, entry) in guard.iter() {
            if !seen.contains(dir) {
                list.push(entry.to_status());
            }
        }

        list.sort_by(|a, b| a.profile.cmp(&b.profile));
        list
    }

    pub async fn start_profile(&self, profile_arg: &str) -> Result<ParallelProfileStatus, String> {
        let (profile_name, profile_dir) = resolve_trusted_profile_dir(&self.main_cfg, profile_arg)?;

        let active_siblings = {
            let mut guard = self.children.lock().await;
            Self::refresh_child_exits_locked(&mut guard).await;

            if let Some(existing) = guard.get(&profile_dir) {
                if existing.state == ParallelRunState::Running {
                    return Err(format!(
                        "parallel profile '{}' is already running (pid={:?})",
                        profile_name, existing.pid
                    ));
                }
            }

            let running_count = guard
                .values()
                .filter(|e| e.state == ParallelRunState::Running)
                .count();
            if running_count >= self.main_cfg.parallel.max_daemons {
                return Err(format!(
                    "max parallel daemons limit reached ({running_count}/{})",
                    self.main_cfg.parallel.max_daemons
                ));
            }

            guard
                .values()
                .filter(|e| e.state == ParallelRunState::Running)
                .map(|e| e.node_id.clone())
                .collect::<Vec<_>>()
        };

        let prepared = prepare_effective_profile_config(
            &self.main_cfg,
            &profile_name,
            &profile_dir,
            &active_siblings,
        )?;

        std::fs::create_dir_all(&prepared.runtime_dir).map_err(|e| {
            format!(
                "failed to create runtime dir '{}': {e}",
                prepared.runtime_dir.display()
            )
        })?;
        std::fs::create_dir_all(&prepared.effective_config.temp_root_dir).map_err(|e| {
            format!(
                "failed to create temp_root_dir '{}': {e}",
                prepared.effective_config.temp_root_dir.display()
            )
        })?;
        std::fs::create_dir_all(&prepared.effective_config.extensions_dir).map_err(|e| {
            format!(
                "failed to create extensions_dir '{}': {e}",
                prepared.effective_config.extensions_dir.display()
            )
        })?;
        if self.main_cfg.parallel.isolate_home {
            let home_dir = profile_dir.join("home");
            std::fs::create_dir_all(&home_dir).map_err(|e| {
                format!(
                    "failed to create profile home '{}': {e}",
                    home_dir.display()
                )
            })?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(&home_dir, std::fs::Permissions::from_mode(0o700));
                let _ = std::fs::set_permissions(
                    &prepared.runtime_dir,
                    std::fs::Permissions::from_mode(0o700),
                );
            }
        }

        let effective_toml = toml::to_string_pretty(&prepared.effective_config)
            .map_err(|e| format!("failed to serialize effective daemon config: {e}"))?;
        std::fs::write(&prepared.effective_config_path, &effective_toml).map_err(|e| {
            format!(
                "failed to write {}: {e}",
                prepared.effective_config_path.display()
            )
        })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(
                &prepared.effective_config_path,
                std::fs::Permissions::from_mode(0o600),
            );
        }

        let stdout_file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&prepared.log_path)
            .map_err(|e| format!("failed to open {}: {e}", prepared.log_path.display()))?;
        let stderr_file = stdout_file
            .try_clone()
            .map_err(|e| format!("failed to clone log handle: {e}"))?;

        let mut cmd = tokio::process::Command::new(&self.daemon_binary);
        cmd.arg("daemon")
            .arg("--config")
            .arg(&prepared.effective_config_path)
            .current_dir(&prepared.profile_dir)
            .env_clear()
            .envs(&prepared.env_map)
            .stdin(Stdio::null())
            .stdout(Stdio::from(stdout_file))
            .stderr(Stdio::from(stderr_file));

        #[cfg(unix)]
        {
            cmd.process_group(0);
        }

        let child = cmd.spawn().map_err(|e| {
            let _ = std::fs::remove_file(&prepared.effective_config_path);
            format!(
                "failed to spawn daemon binary '{}': {e}",
                self.daemon_binary.display()
            )
        })?;
        let pid = child.id();

        let entry = ManagedChildEntry {
            profile: prepared.profile.clone(),
            profile_dir: prepared.profile_dir.clone(),
            config_path: prepared.profile_dir.join("daemon.toml"),
            effective_config_path: prepared.effective_config_path.clone(),
            log_path: prepared.log_path.clone(),
            node_id: prepared.effective_config.node_id.clone(),
            taints: prepared.effective_config.taints.clone(),
            state: ParallelRunState::Running,
            pid,
            started_at: Some(Utc::now()),
            exited_at: None,
            last_exit_code: None,
            last_error: None,
            child: Some(child),
        };
        let status = entry.to_status();

        {
            let mut guard = self.children.lock().await;
            guard.insert(prepared.profile_dir, entry);
        }

        Ok(status)
    }

    pub async fn stop_profile(&self, profile_arg: &str) -> Result<ParallelProfileStatus, String> {
        let target_dir =
            if let Ok((_, dir)) = resolve_trusted_profile_dir(&self.main_cfg, profile_arg) {
                dir
            } else {
                let guard = self.children.lock().await;
                guard
                    .values()
                    .find(|e| e.profile == profile_arg)
                    .map(|e| e.profile_dir.clone())
                    .ok_or_else(|| format!("parallel profile '{profile_arg}' not found"))?
            };

        let mut taken_child = {
            let mut guard = self.children.lock().await;
            Self::refresh_child_exits_locked(&mut guard).await;
            let entry = guard
                .get_mut(&target_dir)
                .ok_or_else(|| format!("parallel profile '{profile_arg}' is not running"))?;
            if entry.state != ParallelRunState::Running {
                return Ok(entry.to_status());
            }
            (
                entry.pid,
                entry.child.take(),
                entry.effective_config_path.clone(),
            )
        };

        let exit_code = stop_child_gracefully(taken_child.0, taken_child.1.take()).await;
        let _ = std::fs::remove_file(&taken_child.2);

        let mut guard = self.children.lock().await;
        let entry = guard
            .get_mut(&target_dir)
            .ok_or_else(|| format!("parallel profile '{profile_arg}' disappeared"))?;
        entry.state = ParallelRunState::Exited;
        entry.pid = None;
        entry.exited_at = Some(Utc::now());
        entry.last_exit_code = exit_code;
        Ok(entry.to_status())
    }

    pub async fn shutdown_all(&self) {
        let mut to_stop = Vec::new();
        {
            let mut guard = self.children.lock().await;
            Self::refresh_child_exits_locked(&mut guard).await;
            for (dir, entry) in guard.iter_mut() {
                if entry.state == ParallelRunState::Running {
                    to_stop.push((
                        dir.clone(),
                        entry.pid,
                        entry.child.take(),
                        entry.effective_config_path.clone(),
                    ));
                }
            }
        }
        for (dir, pid, child_opt, eff_cfg_path) in to_stop {
            let exit_code = stop_child_gracefully(pid, child_opt).await;
            let _ = std::fs::remove_file(&eff_cfg_path);
            let mut guard = self.children.lock().await;
            if let Some(entry) = guard.get_mut(&dir) {
                entry.state = ParallelRunState::Exited;
                entry.pid = None;
                entry.exited_at = Some(Utc::now());
                entry.last_exit_code = exit_code;
            }
        }
    }
}

async fn stop_child_gracefully(
    pid_opt: Option<u32>,
    child_opt: Option<tokio::process::Child>,
) -> Option<i32> {
    let mut child = child_opt?;

    #[cfg(unix)]
    if let Some(pid) = pid_opt.or_else(|| child.id()) {
        if pid > 1 {
            extern "C" {
                fn kill(pid: i32, sig: i32) -> i32;
            }
            unsafe {
                let _ = kill(pid as i32, 15);
            }
        }
    }
    #[cfg(not(unix))]
    let _ = pid_opt;

    match tokio::time::timeout(Duration::from_secs(5), child.wait()).await {
        Ok(Ok(status)) => return status.code(),
        Ok(Err(_)) => return None,
        Err(_) => {}
    }

    #[cfg(unix)]
    if let Some(pid) = pid_opt.or_else(|| child.id()) {
        if pid > 1 {
            extern "C" {
                fn kill(pid: i32, sig: i32) -> i32;
            }
            unsafe {
                let _ = kill(-(pid as i32), 9);
            }
        }
    }
    let _ = child.kill().await;
    child.wait().await.ok().and_then(|s| s.code())
}

#[cfg(unix)]
async fn handle_uds_connection(sup: ParallelSupervisor, stream: tokio::net::UnixStream) {
    let (reader, mut writer) = tokio::io::split(stream);
    let mut lines = BufReader::new(reader).lines();
    let Ok(Some(line)) = lines.next_line().await else {
        return;
    };

    let resp = match serde_json::from_str::<SupervisorRequest>(&line) {
        Ok(SupervisorRequest::Status) | Ok(SupervisorRequest::List) => sup.status().await,
        Ok(SupervisorRequest::Start { profile }) => match sup.start_profile(&profile).await {
            Ok(st) => SupervisorResponse {
                ok: true,
                error: None,
                main_node_id: Some(sup.main_cfg.node_id.to_string()),
                control_socket: Some(sup.control_socket.clone()),
                trusted_roots: sup.main_cfg.parallel.effective_trusted_roots(),
                max_daemons: sup.main_cfg.parallel.max_daemons,
                profiles: vec![st],
            },
            Err(err) => SupervisorResponse {
                ok: false,
                error: Some(err),
                main_node_id: Some(sup.main_cfg.node_id.to_string()),
                control_socket: Some(sup.control_socket.clone()),
                trusted_roots: sup.main_cfg.parallel.effective_trusted_roots(),
                max_daemons: sup.main_cfg.parallel.max_daemons,
                profiles: Vec::new(),
            },
        },
        Ok(SupervisorRequest::Stop { profile }) => match sup.stop_profile(&profile).await {
            Ok(st) => SupervisorResponse {
                ok: true,
                error: None,
                main_node_id: Some(sup.main_cfg.node_id.to_string()),
                control_socket: Some(sup.control_socket.clone()),
                trusted_roots: sup.main_cfg.parallel.effective_trusted_roots(),
                max_daemons: sup.main_cfg.parallel.max_daemons,
                profiles: vec![st],
            },
            Err(err) => SupervisorResponse {
                ok: false,
                error: Some(err),
                main_node_id: Some(sup.main_cfg.node_id.to_string()),
                control_socket: Some(sup.control_socket.clone()),
                trusted_roots: sup.main_cfg.parallel.effective_trusted_roots(),
                max_daemons: sup.main_cfg.parallel.max_daemons,
                profiles: Vec::new(),
            },
        },
        Err(err) => SupervisorResponse {
            ok: false,
            error: Some(format!("invalid supervisor request JSON: {err}")),
            main_node_id: None,
            control_socket: Some(sup.control_socket.clone()),
            trusted_roots: Vec::new(),
            max_daemons: 0,
            profiles: Vec::new(),
        },
    };

    if let Ok(json_line) = serde_json::to_string(&resp) {
        let _ = writer.write_all(json_line.as_bytes()).await;
        let _ = writer.write_all(b"\n").await;
        let _ = writer.flush().await;
    }
}

#[cfg(unix)]
pub async fn send_supervisor_request(
    socket_path: &Path,
    req: &SupervisorRequest,
) -> Result<SupervisorResponse, String> {
    let stream = tokio::net::UnixStream::connect(socket_path)
        .await
        .map_err(|e| {
            format!(
                "failed to connect to main-daemon parallel supervisor socket '{}' (is the main `ragents daemon` running with `[parallel] enabled = true`?): {e}",
                socket_path.display()
            )
        })?;
    let (reader, mut writer) = tokio::io::split(stream);
    let mut payload =
        serde_json::to_string(req).map_err(|e| format!("serialize supervisor request: {e}"))?;
    payload.push('\n');
    writer
        .write_all(payload.as_bytes())
        .await
        .map_err(|e| format!("write supervisor request: {e}"))?;
    writer
        .flush()
        .await
        .map_err(|e| format!("flush supervisor request: {e}"))?;

    let mut lines = BufReader::new(reader).lines();
    let resp_line = lines
        .next_line()
        .await
        .map_err(|e| format!("read supervisor response: {e}"))?
        .ok_or_else(|| "supervisor closed connection without response".to_string())?;
    serde_json::from_str::<SupervisorResponse>(&resp_line)
        .map_err(|e| format!("parse supervisor response: {e}"))
}

#[cfg(not(unix))]
pub async fn send_supervisor_request(
    _socket_path: &Path,
    _req: &SupervisorRequest,
) -> Result<SupervisorResponse, String> {
    Err("parallel supervisor Unix socket is only supported on Unix platforms".to_string())
}
