mod exec_violations;
mod os_drivers;
mod violation;

pub use violation::{
    canonicalize_or_normalize, is_setuid_or_setgid_binary, is_system_executable_dir,
    normalize_violation_to_request_dir,
};
pub(crate) use violation::{is_broad_top_or_home_dir, query_macos_sandbox_violations};

use crate::host::CoreRunSpec;
use ragents_protocol::{CapabilityRequest, DefaultPermissionDecision, PermissionPolicyLayer};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandOutput {
    pub exit_code: i32,
    pub stdout: String,
    pub stderr: String,
    pub error: Option<String>,
}

/// OS Kernel Sandbox enforcement mode for external commands executed by WASM extensions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum SandboxMode {
    /// Automatically enforce OS kernel sandbox (`sandbox-exec` on macOS, `bwrap` on Linux) when available.
    #[default]
    Auto,
    /// Strictly require OS kernel sandbox; fail command execution if the OS sandbox binary is unavailable.
    Enforce,
    /// Disable OS kernel sandbox (still applies hermetic `TMPDIR` environment isolation).
    Disabled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxViolation {
    pub capability: CapabilityRequest,
    pub raw_path: PathBuf,
    pub operation: String,
}

/// Shared, dynamically updatable sandbox policy state for a single activation.
#[derive(Debug)]
pub struct SandboxState {
    mode: SandboxMode,
    workspace_root: PathBuf,
    session_tmp_dir: PathBuf,
    restrict_reads: bool,
    interactive_filesystem_ask: bool,
    writable_paths: Mutex<Vec<PathBuf>>,
    denied_write_paths: Mutex<Vec<PathBuf>>,
    denied_read_paths: Mutex<Vec<PathBuf>>,
    allowed_read_paths: Mutex<Vec<PathBuf>>,
    filtered_env: Mutex<Vec<String>>,
}

impl SandboxState {
    pub fn from_run_spec(run_spec: &CoreRunSpec) -> Self {
        let state = Self::from_policy_with_tmp_dirs(
            SandboxMode::Auto,
            &run_spec.workspace_root,
            &run_spec.session_tmp_dir,
            &run_spec.extra_tmp_dirs,
            &run_spec.ancestor_tmp_dirs,
            &run_spec.effective_permissions,
        );
        for ext in &run_spec.effective_config.extensions {
            state.add_filtered_env(&ext.filter_env);
        }
        state
    }

    pub fn from_policy(
        mode: SandboxMode,
        workspace_root: &Path,
        session_tmp_dir: &Path,
        policy: &PermissionPolicyLayer,
    ) -> Self {
        Self::from_policy_with_tmp_dirs(mode, workspace_root, session_tmp_dir, &[], &[], policy)
    }

    pub fn from_policy_with_extra_tmp(
        mode: SandboxMode,
        workspace_root: &Path,
        session_tmp_dir: &Path,
        extra_tmp_dirs: &[PathBuf],
        policy: &PermissionPolicyLayer,
    ) -> Self {
        Self::from_policy_with_tmp_dirs(
            mode,
            workspace_root,
            session_tmp_dir,
            extra_tmp_dirs,
            &[],
            policy,
        )
    }

    pub fn from_policy_with_tmp_dirs(
        mode: SandboxMode,
        workspace_root: &Path,
        session_tmp_dir: &Path,
        extra_tmp_dirs: &[PathBuf],
        ancestor_tmp_dirs: &[PathBuf],
        policy: &PermissionPolicyLayer,
    ) -> Self {
        let _ = std::fs::create_dir_all(session_tmp_dir);
        let mut writable_paths = vec![workspace_root.to_path_buf(), session_tmp_dir.to_path_buf()];
        let mut denied_write_paths = Vec::new();
        let mut denied_read_paths = Vec::new();
        let mut allowed_read_paths =
            vec![workspace_root.to_path_buf(), session_tmp_dir.to_path_buf()];
        for extra in extra_tmp_dirs {
            let _ = std::fs::create_dir_all(extra);
            if !writable_paths.contains(extra) {
                writable_paths.push(extra.clone());
            }
            if !allowed_read_paths.contains(extra) {
                allowed_read_paths.push(extra.clone());
            }
        }
        for anc in ancestor_tmp_dirs {
            if anc.is_dir() {
                if !writable_paths.contains(anc) {
                    writable_paths.push(anc.clone());
                }
                if !allowed_read_paths.contains(anc) {
                    allowed_read_paths.push(anc.clone());
                }
            }
        }

        let resolve = |raw: &str| -> PathBuf {
            let expanded = if raw == "~" || raw.starts_with("~/") {
                if let Ok(home) = std::env::var("HOME").or_else(|_| std::env::var("USERPROFILE")) {
                    let tail = raw.strip_prefix("~/").unwrap_or("");
                    if tail.is_empty() {
                        PathBuf::from(home)
                    } else {
                        Path::new(&home).join(tail)
                    }
                } else {
                    PathBuf::from(raw)
                }
            } else {
                PathBuf::from(raw)
            };
            if expanded.is_absolute() {
                expanded
            } else {
                workspace_root.join(expanded)
            }
        };

        if let Some(ref fw) = policy.file_write {
            if let Some(ref allows) = fw.allow {
                for pat in allows {
                    if pat != "*" {
                        writable_paths.push(resolve(pat));
                    }
                }
            }
            if let Some(ref denies) = fw.deny {
                for pat in denies {
                    if pat != "*" {
                        denied_write_paths.push(resolve(pat));
                    }
                }
            }
        }

        if let Some(ref cwd_rules) = policy.command_work_dir {
            if let Some(ref allows) = cwd_rules.allow {
                for pat in allows {
                    if pat != "*" {
                        writable_paths.push(resolve(pat));
                    }
                }
            }
        }

        let has_wildcard_write = policy
            .file_write
            .as_ref()
            .and_then(|fw| fw.allow.as_ref())
            .is_some_and(|a| a.iter().any(|p| p == "*"));

        let mut restrict_reads = false;
        if let Some(ref fr) = policy.file_read {
            if let Some(ref denies) = fr.deny {
                for pat in denies {
                    if pat != "*" {
                        denied_read_paths.push(resolve(pat));
                    }
                }
            }
            let has_wildcard = fr
                .allow
                .as_ref()
                .map(|a| a.iter().any(|p| p == "*"))
                .unwrap_or(false);
            if let Some(ref allows) = fr.allow {
                for pat in allows {
                    if pat != "*" {
                        allowed_read_paths.push(resolve(pat));
                    }
                }
            }
            if !has_wildcard
                && !has_wildcard_write
                && matches!(
                    fr.default,
                    Some(DefaultPermissionDecision::Ask | DefaultPermissionDecision::Deny)
                )
            {
                restrict_reads = true;
            }
        }

        Self {
            mode,
            workspace_root: workspace_root.to_path_buf(),
            session_tmp_dir: session_tmp_dir.to_path_buf(),
            restrict_reads,
            interactive_filesystem_ask: !policy.is_filesystem_without_ask(),
            writable_paths: Mutex::new(writable_paths),
            denied_write_paths: Mutex::new(denied_write_paths),
            denied_read_paths: Mutex::new(denied_read_paths),
            allowed_read_paths: Mutex::new(allowed_read_paths),
            filtered_env: Mutex::new(Vec::new()),
        }
    }

    pub fn interactive_filesystem_ask(&self) -> bool {
        self.interactive_filesystem_ask
    }

    pub fn add_filtered_env(&self, patterns: &[String]) {
        let mut guard = self.filtered_env.lock().expect("filtered_env poisoned");
        for pat in patterns {
            let trimmed = pat.trim();
            if !trimmed.is_empty() && !guard.iter().any(|existing| existing == trimmed) {
                guard.push(trimmed.to_string());
            }
        }
    }

    pub fn allow_writable_path(&self, path: impl Into<PathBuf>) {
        let p = path.into();
        let mut guard = self.writable_paths.lock().expect("writable_paths poisoned");
        if p.exists() && p.is_dir() {
            if !guard.contains(&p) {
                guard.push(p);
            }
        } else {
            if let Some(parent) = p.parent() {
                let parent_buf = parent.to_path_buf();
                if !is_broad_top_or_home_dir(&parent_buf) && !guard.contains(&parent_buf) {
                    guard.push(parent_buf);
                }
            }
            if !guard.contains(&p) {
                guard.push(p);
            }
        }
    }

    pub fn allow_readable_path(&self, path: impl Into<PathBuf>) {
        let p = path.into();
        let mut guard = self
            .allowed_read_paths
            .lock()
            .expect("allowed_read_paths poisoned");
        if !guard.contains(&p) {
            guard.push(p);
        }
    }

    pub fn apply_capability_grant(&self, cap: &CapabilityRequest) {
        match cap {
            CapabilityRequest::FileWrite { path } => self.allow_writable_path(path.clone()),
            CapabilityRequest::FileRead { path } => self.allow_readable_path(path.clone()),
            CapabilityRequest::CommandWorkDir { work_dir } => {
                self.allow_writable_path(work_dir.clone())
            }
            CapabilityRequest::Http { .. } => {}
        }
    }

    pub fn revoke_temporary_path(&self, path: &Path) {
        let mut w_guard = self.writable_paths.lock().expect("writable_paths poisoned");
        w_guard.retain(|p| p != path);
        if !path.is_dir() {
            if let Some(parent) = path.parent() {
                if parent != self.workspace_root && parent != self.session_tmp_dir {
                    w_guard.retain(|p| p != parent);
                }
            }
        }
        drop(w_guard);

        let mut r_guard = self
            .allowed_read_paths
            .lock()
            .expect("allowed_read_paths poisoned");
        r_guard.retain(|p| p != path);
    }

    pub fn session_tmp_dir(&self) -> &Path {
        &self.session_tmp_dir
    }

    pub fn is_read_denied(&self, path: &Path) -> bool {
        let norm_target = canonicalize_or_normalize(path);
        let denied = self
            .denied_read_paths
            .lock()
            .expect("denied_read_paths poisoned");
        denied.iter().any(|p| {
            let norm_p = canonicalize_or_normalize(p);
            path.starts_with(p) || norm_target.starts_with(&norm_p)
        })
    }
}

#[cfg(test)]
pub(crate) use os_drivers::build_linux_bwrap_command;
pub use os_drivers::{
    apply_filtered_env_to_command, build_macos_seatbelt_profile, env_key_matches_glob,
};
