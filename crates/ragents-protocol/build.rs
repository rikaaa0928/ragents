use std::env;
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Clone, Copy)]
struct Limits {
    warn: usize,
    error: usize,
}

struct LineLimitConfig {
    extensions: Vec<String>,
    ignore_dirs: Vec<String>,
    rust: Limits,
    rust_test: Limits,
    frontend: Limits,
    frontend_test: Limits,
    test_paths: Vec<String>,
    generated_paths: Vec<String>,
}

fn main() {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let Some(repo_root) = find_repo_root(&manifest_dir) else {
        return;
    };
    let config_path = repo_root.join("line-limits.toml");
    println!("cargo:rerun-if-changed={}", config_path.display());

    let cfg_raw = fs::read_to_string(&config_path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", config_path.display()));
    let cfg = parse_config(&cfg_raw);

    let mut errors = Vec::new();
    let mut warnings = Vec::new();

    scan_dir(&repo_root, &repo_root, &cfg, &mut warnings, &mut errors);

    warnings.sort();
    errors.sort();

    for w in &warnings {
        println!("cargo:warning=[line-limit] {w}");
    }

    if !errors.is_empty() {
        panic!(
            "\n[line-limit] {} file(s) exceeded the hard line limit:\n  - {}\n",
            errors.len(),
            errors.join("\n  - ")
        );
    }
}

fn find_repo_root(start: &Path) -> Option<PathBuf> {
    let mut cur = Some(start);
    while let Some(dir) = cur {
        if dir.join("line-limits.toml").is_file() {
            return Some(dir.to_path_buf());
        }
        cur = dir.parent();
    }
    None
}

fn scan_dir(
    repo_root: &Path,
    dir: &Path,
    cfg: &LineLimitConfig,
    warnings: &mut Vec<String>,
    errors: &mut Vec<String>,
) {
    let rel_dir = dir
        .strip_prefix(repo_root)
        .map(normalize_rel)
        .unwrap_or_default();
    if !rel_dir.is_empty() && matches_prefix(&rel_dir, &cfg.generated_paths) {
        return;
    }

    println!("cargo:rerun-if-changed={}", dir.display());

    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    let mut paths: Vec<PathBuf> = entries.flatten().map(|e| e.path()).collect();
    paths.sort();

    for path in paths {
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if path.is_dir() {
            if cfg.ignore_dirs.iter().any(|ignored| ignored == name) {
                continue;
            }
            scan_dir(repo_root, &path, cfg, warnings, errors);
            continue;
        }
        if !path.is_file() {
            continue;
        }
        let Some(ext) = path.extension().and_then(|s| s.to_str()) else {
            continue;
        };
        let dot_ext = format!(".{ext}");
        if !cfg.extensions.iter().any(|e| e == &dot_ext) {
            continue;
        }

        let rel = path
            .strip_prefix(repo_root)
            .map(normalize_rel)
            .unwrap_or_else(|_| normalize_rel(&path));
        if matches_prefix(&rel, &cfg.generated_paths) {
            continue;
        }

        println!("cargo:rerun-if-changed={}", path.display());

        let bytes = fs::read(&path)
            .unwrap_or_else(|e| panic!("failed to read {} for line check: {e}", path.display()));
        let lines = count_lines(&bytes);
        let is_test = matches_prefix(&rel, &cfg.test_paths);
        let is_frontend = matches!(
            dot_ext.as_str(),
            ".ts" | ".tsx" | ".js" | ".jsx" | ".css" | ".scss"
        );

        let (kind, limits) = match (is_frontend, is_test) {
            (true, true) => ("frontend-test", cfg.frontend_test),
            (true, false) => ("frontend", cfg.frontend),
            (false, true) => ("rust-test", cfg.rust_test),
            (false, false) => ("rust", cfg.rust),
        };

        if lines > limits.error {
            errors.push(format!(
                "{rel}: {lines} lines ({kind} hard limit {})",
                limits.error
            ));
        } else if lines > limits.warn {
            warnings.push(format!(
                "{rel}: {lines} lines exceeds {kind} soft limit {} (hard {})",
                limits.warn, limits.error
            ));
        }
    }
}

fn count_lines(bytes: &[u8]) -> usize {
    if bytes.is_empty() {
        return 0;
    }
    let newlines = bytes.iter().filter(|&&b| b == b'\n').count();
    if bytes.ends_with(b"\n") {
        newlines
    } else {
        newlines + 1
    }
}

fn normalize_rel(p: &Path) -> String {
    p.components()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

fn matches_prefix(rel: &str, patterns: &[String]) -> bool {
    patterns.iter().any(|raw| {
        let pat = raw.trim().trim_end_matches('/');
        !pat.is_empty() && (rel == pat || rel.starts_with(&format!("{pat}/")))
    })
}

fn parse_config(raw: &str) -> LineLimitConfig {
    let mut cfg = LineLimitConfig {
        extensions: vec![".rs".into()],
        ignore_dirs: vec![".git".into(), "target".into()],
        rust: Limits {
            warn: 600,
            error: 900,
        },
        rust_test: Limits {
            warn: 800,
            error: 1200,
        },
        frontend: Limits {
            warn: 400,
            error: 600,
        },
        frontend_test: Limits {
            warn: 600,
            error: 1000,
        },
        test_paths: Vec::new(),
        generated_paths: Vec::new(),
    };

    let mut section = String::new();
    let mut active_array: Option<String> = None;

    for raw_line in raw.lines() {
        let line = strip_comment(raw_line).trim();
        if line.is_empty() {
            continue;
        }
        if let Some(ref key) = active_array {
            let ended = collect_array_items(line, key, &mut cfg);
            if ended {
                active_array = None;
            }
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            section = line[1..line.len() - 1].trim().to_string();
            continue;
        }
        let Some((k, v)) = line.split_once('=') else {
            continue;
        };
        let key = k.trim();
        let val = v.trim();

        if val.starts_with('[') {
            if key == "extensions" {
                cfg.extensions.clear();
            } else if key == "ignore_dirs" {
                cfg.ignore_dirs.clear();
            } else if key == "test_paths" {
                cfg.test_paths.clear();
            } else if key == "generated_paths" {
                cfg.generated_paths.clear();
            }
            let ended = collect_array_items(val, key, &mut cfg);
            if !ended {
                active_array = Some(key.to_string());
            }
            continue;
        }

        if let Ok(num) = val.parse::<usize>() {
            let target = match section.as_str() {
                "rust" => Some(&mut cfg.rust),
                "rust_test" => Some(&mut cfg.rust_test),
                "frontend" => Some(&mut cfg.frontend),
                "frontend_test" => Some(&mut cfg.frontend_test),
                _ => None,
            };
            if let Some(lim) = target {
                match key {
                    "warn" => lim.warn = num,
                    "error" => lim.error = num,
                    _ => {}
                }
            }
        }
    }

    cfg
}

fn strip_comment(line: &str) -> &str {
    let mut in_quotes = false;
    let mut escaped = false;
    for (idx, ch) in line.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        match ch {
            '\\' if in_quotes => escaped = true,
            '"' => in_quotes = !in_quotes,
            '#' if !in_quotes => return &line[..idx],
            _ => {}
        }
    }
    line
}

fn collect_array_items(fragment: &str, key: &str, cfg: &mut LineLimitConfig) -> bool {
    let dest = match key {
        "extensions" => &mut cfg.extensions,
        "ignore_dirs" => &mut cfg.ignore_dirs,
        "test_paths" => &mut cfg.test_paths,
        "generated_paths" => &mut cfg.generated_paths,
        _ => return fragment.contains(']'),
    };
    let mut rest = fragment;
    while let Some(start) = rest.find('"') {
        let after = &rest[start + 1..];
        let Some(end) = after.find('"') else {
            break;
        };
        dest.push(after[..end].to_string());
        rest = &after[end + 1..];
    }
    fragment.contains(']')
}
