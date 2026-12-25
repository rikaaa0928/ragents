use super::violation::{escape_sbpl, expand_canonical_paths, is_setuid_or_setgid_binary};
use super::CommandOutput;
use std::path::{Path, PathBuf};

pub fn build_macos_seatbelt_profile(
    writable_paths: &[PathBuf],
    denied_write_paths: &[PathBuf],
    denied_read_paths: &[PathBuf],
    allowed_read_paths: &[PathBuf],
    restrict_reads: bool,
    trace_tag: &str,
) -> String {
    let tag = escape_sbpl(trace_tag);
    let mut profile = format!(
        "(version 1)\n\
         (allow default)\n\
         (deny file-write* (with message \"{tag}\"))\n\
         (allow file-write*\n\
           (literal \"/dev/null\")\n\
           (literal \"/dev/zero\")\n\
           (literal \"/dev/random\")\n\
           (literal \"/dev/urandom\")\n\
           (literal \"/dev/tty\")\n\
           (literal \"/dev/dtracehelper\")\n\
           (subpath \"/dev/fd\")\n"
    );

    for p in expand_canonical_paths(writable_paths) {
        profile.push_str(&format!("  (subpath \"{}\")\n", escape_sbpl(&p)));
    }
    profile.push_str(")\n");

    let expanded_denied_write = expand_canonical_paths(denied_write_paths);
    if !expanded_denied_write.is_empty() {
        profile.push_str(&format!("(deny file-write* (with message \"{tag}\")\n"));
        for p in expanded_denied_write {
            profile.push_str(&format!("  (subpath \"{}\")\n", escape_sbpl(&p)));
        }
        profile.push_str(")\n");
    }

    if restrict_reads {
        profile.push_str(&format!(
            "(deny file-read-data (with message \"{tag}\")\n\
               (subpath \"/Users\")\n\
               (subpath \"/Volumes\")\n\
               (subpath \"/private/tmp\")\n\
               (subpath \"/tmp\")\n\
             )\n"
        ));
        let mut readable_all = writable_paths.to_vec();
        readable_all.extend_from_slice(allowed_read_paths);
        let expanded_readable = expand_canonical_paths(&readable_all);
        if !expanded_readable.is_empty() {
            profile.push_str("(allow file-read-data\n");
            let mut ancestor_literals = std::collections::BTreeSet::new();
            for p in &expanded_readable {
                profile.push_str(&format!("  (subpath \"{}\")\n", escape_sbpl(p)));
                let mut cur = Path::new(p).parent();
                while let Some(anc) = cur {
                    let anc_str = anc.to_string_lossy();
                    if anc_str.is_empty() || anc_str == "/" {
                        break;
                    }
                    if !expanded_readable.contains(anc_str.as_ref()) {
                        ancestor_literals.insert(anc_str.into_owned());
                    }
                    cur = anc.parent();
                }
            }
            for anc in ancestor_literals {
                profile.push_str(&format!("  (literal \"{}\")\n", escape_sbpl(&anc)));
            }
            profile.push_str(")\n");
        }
    }

    let expanded_allowed_read = expand_canonical_paths(allowed_read_paths);
    if !expanded_allowed_read.is_empty() {
        profile.push_str("(allow file-read-data\n");
        for p in &expanded_allowed_read {
            profile.push_str(&format!("  (subpath \"{}\")\n", escape_sbpl(p)));
        }
        profile.push_str(")\n");
    }

    let expanded_denied_read = expand_canonical_paths(denied_read_paths);
    if !expanded_denied_read.is_empty() {
        profile.push_str(&format!("(deny file-read-data (with message \"{tag}\")\n"));
        for p in expanded_denied_read {
            profile.push_str(&format!("  (subpath \"{}\")\n", escape_sbpl(&p)));
        }
        profile.push_str(")\n");
    }

    let mut setuid_literals = std::collections::BTreeSet::new();
    for p in expand_canonical_paths(writable_paths)
        .into_iter()
        .chain(expanded_allowed_read)
    {
        if is_setuid_or_setgid_binary(Path::new(&p)) {
            setuid_literals.insert(p);
        }
    }
    for bin in setuid_literals {
        profile.push_str(&format!(
            "(allow process-exec (with no-sandbox) (literal \"{}\"))\n",
            escape_sbpl(&bin)
        ));
    }

    profile
}

pub(super) fn is_linux_bwrap_usable() -> bool {
    static USABLE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *USABLE.get_or_init(|| {
        if !Path::new("/usr/bin/bwrap").exists() {
            return false;
        }
        std::process::Command::new("/usr/bin/bwrap")
            .args(["--ro-bind", "/", "/", "--", "true"])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
    })
}

fn canonical_existing_paths(paths: &[PathBuf]) -> Vec<PathBuf> {
    let mut set = std::collections::BTreeSet::new();
    for p in paths {
        if let Ok(canon) = std::fs::canonicalize(p) {
            set.insert(canon);
        }
    }
    let mut out: Vec<PathBuf> = set.into_iter().collect();
    out.sort_by(|a, b| {
        a.components()
            .count()
            .cmp(&b.components().count())
            .then_with(|| a.cmp(b))
    });
    out
}

pub(crate) fn build_linux_bwrap_command(
    work_dir: &Path,
    command: &str,
    writable_paths: &[PathBuf],
    denied_write_paths: &[PathBuf],
    denied_read_paths: &[PathBuf],
    allowed_read_paths: &[PathBuf],
    restrict_reads: bool,
) -> tokio::process::Command {
    let mut c = tokio::process::Command::new("/usr/bin/bwrap");
    c.arg("--ro-bind")
        .arg("/")
        .arg("/")
        .arg("--dev")
        .arg("/dev")
        .arg("--proc")
        .arg("/proc");

    // Preserve GPU compute & shared-memory device nodes inside the bwrap /dev mount
    for dev_node in ["/dev/kfd", "/dev/dri", "/dev/shm", "/dev/udmabuf"] {
        if Path::new(dev_node).exists() {
            c.arg("--dev-bind-try").arg(dev_node).arg(dev_node);
        }
    }
    if let Ok(entries) = std::fs::read_dir("/dev") {
        for entry in entries.flatten() {
            let name = entry.file_name();
            if let Some(s) = name.to_str() {
                if s.starts_with("nvidia") {
                    let p = entry.path();
                    c.arg("--dev-bind-try").arg(&p).arg(&p);
                }
            }
        }
    }

    let writable_canon = canonical_existing_paths(writable_paths);
    let allowed_read_canon = canonical_existing_paths(allowed_read_paths);
    let denied_write_canon = canonical_existing_paths(denied_write_paths);
    let denied_read_canon = canonical_existing_paths(denied_read_paths);

    if restrict_reads {
        let mut sensitive_candidates: Vec<PathBuf> = [
            "/home",
            "/var/home",
            "/root",
            "/tmp",
            "/var/tmp",
            "/mnt",
            "/media",
            "/run/media",
            "/run/user",
            "/Users",
            "/Volumes",
        ]
        .into_iter()
        .map(PathBuf::from)
        .collect();
        sensitive_candidates.push(std::env::temp_dir());
        if let Ok(home) = std::env::var("HOME").or_else(|_| std::env::var("USERPROFILE")) {
            let home_p = PathBuf::from(home);
            if let Some(parent) = home_p.parent() {
                if parent != Path::new("/") {
                    sensitive_candidates.push(parent.to_path_buf());
                } else {
                    sensitive_candidates.push(home_p);
                }
            }
        }
        let mut base_set = std::collections::BTreeSet::new();
        for cand in sensitive_candidates {
            if cand.is_dir() {
                if let Ok(canon) = std::fs::canonicalize(&cand) {
                    base_set.insert(canon);
                }
            }
        }
        for base in base_set {
            if base == Path::new("/") {
                continue;
            }
            let covered_by_readable = writable_canon
                .iter()
                .chain(allowed_read_canon.iter())
                .any(|r| base.starts_with(r));
            if !covered_by_readable {
                c.arg("--tmpfs").arg(&base);
            }
        }

        for p in &allowed_read_canon {
            if !writable_canon.iter().any(|w| p == w) {
                c.arg("--ro-bind").arg(p).arg(p);
            }
        }
    }

    for p in &writable_canon {
        c.arg("--bind").arg(p).arg(p);
    }
    for p in &denied_write_canon {
        c.arg("--ro-bind").arg(p).arg(p);
    }
    for p in &denied_read_canon {
        if p.is_dir() {
            c.arg("--tmpfs").arg(p);
        } else {
            c.arg("--ro-bind").arg("/dev/null").arg(p);
        }
    }

    c.arg("--chdir")
        .arg(work_dir)
        .arg("sh")
        .arg("-c")
        .arg(command);
    c
}

pub(super) fn command_error(error: impl ToString) -> CommandOutput {
    CommandOutput {
        exit_code: -1,
        stdout: String::new(),
        stderr: String::new(),
        error: Some(error.to_string()),
    }
}

/// Removes environment variables matching `patterns` (supporting exact names like `"MY_SECRET_KEY"`
/// as well as `*` glob patterns like `"MY_EXT_*"` or `"*_TOKEN"`) from `cmd`.
pub fn apply_filtered_env_to_command(cmd: &mut tokio::process::Command, patterns: &[String]) {
    if patterns.is_empty() {
        return;
    }
    let current_env_keys: Vec<String> = std::env::vars().map(|(k, _)| k).collect();
    for raw_pat in patterns {
        let pat = raw_pat.trim();
        if pat.is_empty() {
            continue;
        }
        if pat.contains('*') {
            for key in &current_env_keys {
                if env_key_matches_glob(pat, key) {
                    cmd.env_remove(key);
                }
            }
        } else {
            cmd.env_remove(pat);
        }
    }
}

pub fn env_key_matches_glob(pattern: &str, text: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    let parts: Vec<&str> = pattern.split('*').collect();
    if parts.len() == 1 {
        return pattern == text;
    }
    let mut rem = text;
    for (idx, part) in parts.iter().enumerate() {
        if part.is_empty() {
            continue;
        }
        if idx == 0 {
            let Some(rest) = rem.strip_prefix(part) else {
                return false;
            };
            rem = rest;
        } else if idx == parts.len() - 1 {
            return rem.ends_with(part);
        } else {
            let Some(pos) = rem.find(part) else {
                return false;
            };
            rem = &rem[pos + part.len()..];
        }
    }
    true
}
