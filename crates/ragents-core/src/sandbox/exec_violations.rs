use super::os_drivers::{
    apply_filtered_env_to_command, build_linux_bwrap_command, build_macos_seatbelt_profile,
    command_error, is_linux_bwrap_usable,
};
use super::violation::{
    canonicalize_or_normalize, closest_existing_dir, extract_sandbox_error_paths_from_text,
    is_setuid_or_setgid_binary, normalize_violation_to_request_dir, query_macos_sandbox_violations,
};
use super::{CommandOutput, SandboxMode, SandboxState, SandboxViolation};
use ragents_protocol::CapabilityRequest;
use std::path::{Path, PathBuf};
use std::time::Duration;
use uuid::Uuid;

impl SandboxState {
    pub async fn execute_command(
        &self,
        work_dir: &Path,
        command: &str,
        timeout_ms: u64,
    ) -> CommandOutput {
        self.execute_command_with_violations(work_dir, command, timeout_ms)
            .await
            .0
    }

    pub async fn execute_command_with_violations(
        &self,
        work_dir: &Path,
        command: &str,
        timeout_ms: u64,
    ) -> (CommandOutput, Vec<SandboxViolation>) {
        let hermetic_tmp = self.session_tmp_dir.join("tmp");
        let _ = std::fs::create_dir_all(&hermetic_tmp);
        let trace_tag = format!("RAGENTS_SB_{}", Uuid::now_v7().simple());

        let mut cmd =
            match self.build_sandboxed_command(work_dir, command, &hermetic_tmp, &trace_tag) {
                Ok(cmd) => cmd,
                Err(err) => return (command_error(err), Vec::new()),
            };

        cmd.stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());

        #[cfg(unix)]
        {
            cmd.process_group(0);
        }

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(error) => return (command_error(error), Vec::new()),
        };

        let os_pid = child.id();
        struct ProcessGroupKillGuard(Option<u32>);
        impl Drop for ProcessGroupKillGuard {
            fn drop(&mut self) {
                #[cfg(unix)]
                if let Some(pid) = self.0 {
                    if pid > 1 {
                        extern "C" {
                            fn kill(pid: i32, sig: i32) -> i32;
                        }
                        // POSIX SIGKILL = 9; negative pid targets the process group `pid`
                        unsafe {
                            let _ = kill(-(pid as i32), 9);
                        }
                    }
                }
            }
        }
        let _pg_guard = ProcessGroupKillGuard(os_pid);

        let stdout_pipe = child.stdout.take();
        let stderr_pipe = child.stderr.take();

        let stdout_task = tokio::spawn(async move {
            let mut buf = Vec::new();
            if let Some(mut out) = stdout_pipe {
                use tokio::io::AsyncReadExt;
                let _ = out.read_to_end(&mut buf).await;
            }
            String::from_utf8_lossy(&buf).into_owned()
        });

        let stderr_task = tokio::spawn(async move {
            let mut buf = Vec::new();
            if let Some(mut err) = stderr_pipe {
                use tokio::io::AsyncReadExt;
                let _ = err.read_to_end(&mut buf).await;
            }
            String::from_utf8_lossy(&buf).into_owned()
        });

        let mut timed_out = false;
        let wait_res = if timeout_ms == 0 {
            Some(child.wait().await)
        } else {
            match tokio::time::timeout(Duration::from_millis(timeout_ms), child.wait()).await {
                Ok(res) => Some(res),
                Err(_) => {
                    timed_out = true;
                    if let Some(pid) = os_pid {
                        crate::process::kill_process_group(pid).await;
                    }
                    let _ = child.kill().await;
                    let _ = child.wait().await;
                    None
                }
            }
        };

        let stdout = stdout_task.await.unwrap_or_default();
        let stderr = stderr_task.await.unwrap_or_default();

        if timed_out {
            let secs = if timeout_ms.is_multiple_of(1000) {
                format!("{}", timeout_ms / 1000)
            } else {
                format!("{:.2}", timeout_ms as f64 / 1000.0)
            };
            return (
                CommandOutput {
                    exit_code: -1,
                    stdout,
                    stderr,
                    error: Some(format!("Command timed out after {secs} seconds")),
                },
                Vec::new(),
            );
        }

        match wait_res.expect("wait_res present when not timed_out") {
            Ok(status) => {
                let exit_code = status.code().unwrap_or(-1);
                let mut violations = Vec::new();

                if exit_code != 0 && self.mode != SandboxMode::Disabled {
                    let combined = format!("{stderr}\n{stdout}");
                    violations = self.extract_violations_from_output(&combined);

                    if violations.is_empty() && cfg!(target_os = "macos") {
                        for (op, raw_path_str) in query_macos_sandbox_violations(&trace_tag).await {
                            let raw_path = PathBuf::from(&raw_path_str);
                            let req_dir = normalize_violation_to_request_dir(&raw_path);
                            let cap = if op.starts_with("file-read") {
                                CapabilityRequest::FileRead { path: req_dir }
                            } else {
                                CapabilityRequest::FileWrite { path: req_dir }
                            };
                            if !violations.iter().any(|v| v.capability == cap) {
                                violations.push(SandboxViolation {
                                    capability: cap,
                                    raw_path,
                                    operation: op,
                                });
                            }
                        }
                    }
                }

                (
                    CommandOutput {
                        exit_code,
                        stdout,
                        stderr,
                        error: None,
                    },
                    violations,
                )
            }
            Err(error) => (command_error(error), Vec::new()),
        }
    }

    fn build_sandboxed_command(
        &self,
        work_dir: &Path,
        command: &str,
        hermetic_tmp: &Path,
        trace_tag: &str,
    ) -> Result<tokio::process::Command, String> {
        let writable = self
            .writable_paths
            .lock()
            .expect("writable_paths poisoned")
            .clone();
        let denied_write = self
            .denied_write_paths
            .lock()
            .expect("denied_write_paths poisoned")
            .clone();
        let denied_read = self
            .denied_read_paths
            .lock()
            .expect("denied_read_paths poisoned")
            .clone();
        let allowed_read = self
            .allowed_read_paths
            .lock()
            .expect("allowed_read_paths poisoned")
            .clone();

        let mut cmd = if self.mode == SandboxMode::Disabled {
            let mut c = tokio::process::Command::new("sh");
            c.arg("-c").arg(command);
            c
        } else if cfg!(target_os = "macos") && Path::new("/usr/bin/sandbox-exec").exists() {
            let profile = build_macos_seatbelt_profile(
                &writable,
                &denied_write,
                &denied_read,
                &allowed_read,
                self.restrict_reads,
                trace_tag,
            );
            let mut c = tokio::process::Command::new("/usr/bin/sandbox-exec");
            c.arg("-p").arg(profile).arg("sh").arg("-c").arg(command);
            c
        } else if cfg!(target_os = "linux") && is_linux_bwrap_usable() {
            let mut c = build_linux_bwrap_command(
                work_dir,
                command,
                &writable,
                &denied_write,
                &denied_read,
                &allowed_read,
                self.restrict_reads,
            );
            c.env("XDG_RUNTIME_DIR", hermetic_tmp);
            c
        } else if self.mode == SandboxMode::Enforce {
            return Err(
                "OS kernel sandbox is set to Enforce, but neither macOS sandbox-exec nor Linux bwrap is available"
                    .to_string(),
            );
        } else {
            let mut c = tokio::process::Command::new("sh");
            c.arg("-c").arg(command);
            c
        };

        cmd.current_dir(work_dir)
            .env("TMPDIR", hermetic_tmp)
            .env("TMP", hermetic_tmp)
            .env("TEMP", hermetic_tmp)
            .env_remove("RAGENTS_API_KEY")
            .env_remove("RAGENTS_AUTH_TOKEN")
            .kill_on_drop(true);

        let filtered = self
            .filtered_env
            .lock()
            .expect("filtered_env poisoned")
            .clone();
        apply_filtered_env_to_command(&mut cmd, &filtered);

        Ok(cmd)
    }

    pub fn workspace_root(&self) -> &Path {
        &self.workspace_root
    }

    pub fn mode(&self) -> SandboxMode {
        self.mode
    }

    pub fn extract_violations_from_output(&self, text: &str) -> Vec<SandboxViolation> {
        let mut violations = Vec::new();
        let extracted = extract_sandbox_error_paths_from_text(text);
        let has_unreadable = extracted.iter().any(|item| {
            !item.is_read_only_fs && !self.is_path_readable(&item.path) && item.path.exists()
        });

        for item in extracted {
            let raw_path = item.path;
            let is_setuid = is_setuid_or_setgid_binary(&raw_path);

            if item.is_read_only_fs {
                if self.is_path_writable(&raw_path) {
                    continue;
                }
                let req_dir = normalize_violation_to_request_dir(&raw_path);
                let cap = CapabilityRequest::FileWrite { path: req_dir };
                if !violations
                    .iter()
                    .any(|v: &SandboxViolation| v.capability == cap)
                {
                    violations.push(SandboxViolation {
                        capability: cap,
                        raw_path,
                        operation: "file-write".to_string(),
                    });
                }
                continue;
            }

            let is_read_violation = !self.is_path_readable(&raw_path) && raw_path.exists();
            if is_setuid && !is_read_violation {
                continue;
            }
            if has_unreadable && !is_read_violation && raw_path.exists() {
                continue;
            }
            if !is_read_violation && self.is_path_writable(&raw_path) {
                continue;
            }
            let req_dir = normalize_violation_to_request_dir(&raw_path);
            let (cap, op) = if is_setuid && is_read_violation {
                (
                    CapabilityRequest::FileRead { path: req_dir },
                    "file-read-data + setuid/setgid exec".to_string(),
                )
            } else if is_read_violation {
                (
                    CapabilityRequest::FileRead { path: req_dir },
                    "file-read-data".to_string(),
                )
            } else {
                (
                    CapabilityRequest::FileWrite { path: req_dir },
                    "file-write".to_string(),
                )
            };
            if !violations
                .iter()
                .any(|v: &SandboxViolation| v.capability == cap)
            {
                violations.push(SandboxViolation {
                    capability: cap,
                    raw_path,
                    operation: op,
                });
            }
        }
        violations
    }

    pub fn build_sandboxed_command_for_process(
        &self,
        work_dir: &Path,
        command: &str,
        trace_tag: &str,
    ) -> Result<tokio::process::Command, String> {
        let hermetic_tmp = self.session_tmp_dir.join("tmp");
        let _ = std::fs::create_dir_all(&hermetic_tmp);
        self.build_sandboxed_command(work_dir, command, &hermetic_tmp, trace_tag)
    }

    pub fn is_path_writable(&self, target: &Path) -> bool {
        let norm_target = canonicalize_or_normalize(target);
        let denied = self
            .denied_write_paths
            .lock()
            .expect("denied_write_paths poisoned")
            .clone();
        for d in &denied {
            let norm_d = canonicalize_or_normalize(d);
            if norm_target.starts_with(&norm_d) {
                return false;
            }
        }
        let writable = self
            .writable_paths
            .lock()
            .expect("writable_paths poisoned")
            .clone();
        for w in &writable {
            let norm_w = canonicalize_or_normalize(w);
            if norm_target.starts_with(&norm_w) {
                return true;
            }
        }
        false
    }

    pub fn is_path_readable(&self, target: &Path) -> bool {
        let norm_target = canonicalize_or_normalize(target);
        let require_exact =
            is_setuid_or_setgid_binary(&norm_target) || is_setuid_or_setgid_binary(target);
        let denied_read = self
            .denied_read_paths
            .lock()
            .expect("denied_read_paths poisoned")
            .clone();
        for d in &denied_read {
            let norm_d = canonicalize_or_normalize(d);
            if norm_target.starts_with(&norm_d) {
                return false;
            }
        }
        let allowed_read = self
            .allowed_read_paths
            .lock()
            .expect("allowed_read_paths poisoned")
            .clone();
        for a in &allowed_read {
            let norm_a = canonicalize_or_normalize(a);
            if require_exact {
                if norm_target == norm_a || target == a.as_path() {
                    return true;
                }
            } else if norm_target.starts_with(&norm_a) {
                return true;
            }
        }
        let denied_write = self
            .denied_write_paths
            .lock()
            .expect("denied_write_paths poisoned")
            .clone();
        for d in &denied_write {
            let norm_d = canonicalize_or_normalize(d);
            if norm_target.starts_with(&norm_d) {
                return false;
            }
        }
        let writable = self
            .writable_paths
            .lock()
            .expect("writable_paths poisoned")
            .clone();
        for w in &writable {
            let norm_w = canonicalize_or_normalize(w);
            if require_exact {
                if norm_target == norm_w || target == w.as_path() {
                    return true;
                }
            } else if norm_target.starts_with(&norm_w) {
                return true;
            }
        }
        false
    }

    pub fn wasi_preopen_dirs(&self) -> (Vec<PathBuf>, Vec<PathBuf>) {
        let writable = self
            .writable_paths
            .lock()
            .expect("writable_paths poisoned")
            .clone();
        let allowed_read = self
            .allowed_read_paths
            .lock()
            .expect("allowed_read_paths poisoned")
            .clone();

        let mut w_dirs = Vec::new();
        for p in writable {
            if let Some(dir) = closest_existing_dir(&p) {
                if !w_dirs.contains(&dir) {
                    w_dirs.push(dir);
                }
            }
        }
        w_dirs.sort();

        let mut r_dirs = Vec::new();
        for p in allowed_read {
            if let Some(dir) = closest_existing_dir(&p) {
                if !w_dirs.contains(&dir) && !r_dirs.contains(&dir) {
                    r_dirs.push(dir);
                }
            }
        }
        r_dirs.sort();

        (w_dirs, r_dirs)
    }
}
