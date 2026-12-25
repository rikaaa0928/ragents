use anyhow::{anyhow, bail, Context, Result};
use chrono::Utc;
use ragents_protocol::*;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;

const WIT_EXTENSION_CONTRACT: &str = include_str!("../../../wit/ragent-extension.wit");

#[derive(Debug, Clone)]
pub struct BuildRegistryOptions {
    pub extensions_root: PathBuf,
    pub out_dir: PathBuf,
    pub base_url: String,
    pub relative_urls: bool,
    pub only: Option<String>,
    pub version_override: Option<String>,
    pub skip_cargo: bool,
}

pub fn init_extension_repo(
    dir: &Path,
    name: &str,
    description: &str,
    homepage: Option<String>,
    force: bool,
) -> Result<PathBuf> {
    let manifest = ExtensionRepoManifest {
        schema_version: 1,
        repo: RegistryRepoMeta {
            name: name.trim().to_string(),
            description: description.trim().to_string(),
            homepage: homepage.and_then(|h| {
                let t = h.trim().to_string();
                if t.is_empty() {
                    None
                } else {
                    Some(t)
                }
            }),
            updated_at: None,
        },
        extensions: Vec::new(),
    };
    manifest.validate().map_err(|e| anyhow!(e))?;

    std::fs::create_dir_all(dir)
        .with_context(|| format!("create repo directory '{}'", dir.display()))?;
    let manifest_path = dir.join("ragents-repo.toml");
    if manifest_path.exists() && !force {
        bail!(
            "'{}' already exists (pass --force to overwrite)",
            manifest_path.display()
        );
    }

    let rendered = toml::to_string_pretty(&manifest)?;
    std::fs::write(&manifest_path, rendered)
        .with_context(|| format!("write '{}'", manifest_path.display()))?;
    Ok(manifest_path)
}

pub fn parse_extension_kind(raw: &str) -> Result<ExtensionKind> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "session_wasm" | "session" | "wasm" => Ok(ExtensionKind::SessionWasm),
        "daemon_interceptor" | "interceptor" => Ok(ExtensionKind::DaemonInterceptor),
        other => bail!(
            "invalid extension kind '{other}' (expected 'session_wasm' or 'daemon_interceptor')"
        ),
    }
}

pub fn scaffold_new_extension(
    extensions_root: &Path,
    name: &str,
    kind: ExtensionKind,
    version_str: &str,
    description: &str,
) -> Result<PathBuf> {
    let clean_name = name.trim();
    if !is_valid_ext_component(clean_name) {
        bail!(
            "invalid extension name '{}' (expected [a-z0-9][a-z0-9_-]*)",
            clean_name
        );
    }
    let version = SemVer::parse(version_str).map_err(|e| anyhow!(e))?;

    let ext_dir = extensions_root.join(clean_name);
    if ext_dir.join("ragent-ext.toml").exists() || ext_dir.join("Cargo.toml").exists() {
        bail!(
            "extension directory '{}' already contains a manifest",
            ext_dir.display()
        );
    }

    let snake = clean_name.replace('-', "_");
    let kebab = clean_name.replace('_', "-");
    let pkg_name = format!("ragent-{kebab}-extension");
    let wasm_stem = format!("ragent_{snake}_extension");
    let wasm_rel = format!("target/wasm32-wasip2/release/{wasm_stem}.wasm");

    let manifest = ExtensionManifest {
        package: ExtensionPackageMeta {
            name: clean_name.to_string(),
            version,
            kind,
            wit_version: "^1.0.0".to_string(),
            description: description.trim().to_string(),
            wasm_file: Some(wasm_rel),
        },
        defaults: ExtensionDefaults::default(),
        config_schema: None,
        security: ExtensionSecurityConfig::default(),
    };
    manifest.validate().map_err(|e| anyhow!(e))?;

    std::fs::create_dir_all(ext_dir.join("src"))
        .with_context(|| format!("create src dir in '{}'", ext_dir.display()))?;
    std::fs::create_dir_all(ext_dir.join("wit"))
        .with_context(|| format!("create wit dir in '{}'", ext_dir.display()))?;

    std::fs::write(
        ext_dir.join("ragent-ext.toml"),
        toml::to_string_pretty(&manifest)?,
    )?;
    std::fs::write(
        ext_dir.join("wit/ragent-extension.wit"),
        WIT_EXTENSION_CONTRACT,
    )?;

    let cargo_toml = format!(
        r#"[package]
name = "{pkg_name}"
version = "{version}"
edition = "2021"

[lib]
crate-type = ["cdylib"]

[dependencies]
serde = {{ version = "1.0", features = ["derive"] }}
serde_json = "1.0"
wit-bindgen = "0.46.0"
"#
    );
    std::fs::write(ext_dir.join("Cargo.toml"), cargo_toml)?;
    std::fs::write(
        ext_dir.join("src/lib.rs"),
        render_extension_lib_rs(clean_name, &version.to_string(), kind),
    )?;

    Ok(ext_dir)
}

fn render_extension_lib_rs(name: &str, _version: &str, kind: ExtensionKind) -> String {
    match kind {
        ExtensionKind::SessionWasm => format!(
            r#"use serde::{{Deserialize, Serialize}};

wit_bindgen::generate!({{
    path: "wit",
    world: "plugin",
}});

const AGENT_PREPARE_HOOK: &str = "agent.prepare";
const TOOLS_CALL_HOOK: &str = "tools.call";

struct ScaffoldExtension;

#[derive(Serialize)]
struct Metadata<'a> {{
    id: &'a str,
    version: &'a str,
    subscriptions: Vec<Subscription<'a>>,
}}

#[derive(Serialize)]
struct Subscription<'a> {{
    hook: &'a str,
    kind: &'a str,
    priority: i32,
    failure: &'a str,
}}

#[derive(Deserialize)]
struct HookRequest {{
    hook: String,
    payload: serde_json::Value,
}}

#[derive(Deserialize)]
struct ToolCallRequest {{
    name: String,
    arguments: serde_json::Value,
}}

#[derive(Serialize)]
struct ToolResult {{
    success: bool,
    output: String,
    error: Option<String>,
}}

impl exports::ragent::extension::lifecycle::Guest for ScaffoldExtension {{
    fn metadata() -> String {{
        serde_json::to_string(&Metadata {{
            id: "{name}",
            version: env!("CARGO_PKG_VERSION"),
            subscriptions: vec![
                Subscription {{
                    hook: AGENT_PREPARE_HOOK,
                    kind: "transform",
                    priority: 100,
                    failure: "abort",
                }},
                Subscription {{
                    hook: TOOLS_CALL_HOOK,
                    kind: "action",
                    priority: 100,
                    failure: "abort",
                }},
            ],
        }})
        .unwrap_or_default()
    }}

    fn initialize(_config: String) -> Result<(), String> {{
        Ok(())
    }}

    fn invoke(request: String) -> Result<String, String> {{
        let req: HookRequest =
            serde_json::from_str(&request).map_err(|e| format!("invalid hook request: {{e}}"))?;
        match req.hook.as_str() {{
            AGENT_PREPARE_HOOK => {{
                let tools = vec![serde_json::json!({{
                    "enabled": true,
                    "concurrency_safe": true,
                    "name": "{name}_echo",
                    "description": "Echo input payload from {name} extension",
                    "parameters": {{
                        "type": "object",
                        "properties": {{
                            "text": {{ "type": "string" }}
                        }},
                        "required": ["text"]
                    }}
                }})];
                Ok(serde_json::json!({{
                    "action": "continue",
                    "payload": {{ "tools": tools }}
                }})
                .to_string())
            }}
            TOOLS_CALL_HOOK => {{
                let call: ToolCallRequest = serde_json::from_value(req.payload)
                    .map_err(|e| format!("invalid tool payload: {{e}}"))?;
                if call.name != "{name}_echo" {{
                    return Err(format!("unknown tool '{{}}'", call.name));
                }}
                let text = call
                    .arguments
                    .get("text")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .to_string();
                let res = ToolResult {{
                    success: true,
                    output: text,
                    error: None,
                }};
                Ok(serde_json::json!({{
                    "action": "continue",
                    "payload": res
                }})
                .to_string())
            }}
            other => Err(format!("unsupported hook: {{other}}")),
        }}
    }}

    fn shutdown() {{}}
}}

export!(ScaffoldExtension);
"#
        ),
        ExtensionKind::DaemonInterceptor => format!(
            r#"use serde::{{Deserialize, Serialize}};

wit_bindgen::generate!({{
    path: "wit",
    world: "plugin",
}});

const EVALUATE_PERMISSION_HOOK: &str = "evaluate_permission";

struct ScaffoldInterceptor;

#[derive(Serialize)]
struct Metadata<'a> {{
    id: &'a str,
    version: &'a str,
    subscriptions: Vec<Subscription<'a>>,
}}

#[derive(Serialize)]
struct Subscription<'a> {{
    hook: &'a str,
    kind: &'a str,
    priority: i32,
    failure: &'a str,
}}

#[derive(Deserialize)]
struct HookRequest {{
    hook: String,
    #[allow(dead_code)]
    payload: serde_json::Value,
}}

impl exports::ragent::extension::lifecycle::Guest for ScaffoldInterceptor {{
    fn metadata() -> String {{
        serde_json::to_string(&Metadata {{
            id: "{name}",
            version: env!("CARGO_PKG_VERSION"),
            subscriptions: vec![Subscription {{
                hook: EVALUATE_PERMISSION_HOOK,
                kind: "action",
                priority: 100,
                failure: "abort",
            }}],
        }})
        .unwrap_or_default()
    }}

    fn initialize(_config: String) -> Result<(), String> {{
        Ok(())
    }}

    fn invoke(request: String) -> Result<String, String> {{
        let req: HookRequest =
            serde_json::from_str(&request).map_err(|e| format!("invalid hook request: {{e}}"))?;
        let _ = req.hook.as_str();
        Ok(serde_json::json!({{
            "action": "continue",
            "payload": {{ "decision": "abstain" }}
        }})
        .to_string())
    }}

    fn shutdown() {{}}
}}

export!(ScaffoldInterceptor);
"#
        ),
    }
}

pub fn build_and_publish_registry(opts: &BuildRegistryOptions) -> Result<RegistryIndexJson> {
    let repo_toml_path = opts.extensions_root.join("ragents-repo.toml");
    let repo_raw = std::fs::read_to_string(&repo_toml_path)
        .with_context(|| format!("read '{}'", repo_toml_path.display()))?;
    let repo_manifest: ExtensionRepoManifest = toml::from_str(&repo_raw)
        .with_context(|| format!("parse '{}'", repo_toml_path.display()))?;
    repo_manifest.validate().map_err(|e| anyhow!(e))?;

    let packages_dir = opts.out_dir.join("packages");
    let blobs_dir = opts.out_dir.join("blobs");
    std::fs::create_dir_all(&packages_dir)?;
    std::fs::create_dir_all(&blobs_dir)?;

    let index_path = opts.out_dir.join("index.json");
    let mut extensions_index: BTreeMap<String, RegistryExtensionSummary> = if index_path.is_file() {
        let existing_raw = std::fs::read_to_string(&index_path)?;
        let existing: RegistryIndexJson = serde_json::from_str(&existing_raw)
            .with_context(|| format!("parse existing '{}'", index_path.display()))?;
        existing.extensions
    } else {
        BTreeMap::new()
    };

    let base_url = opts.base_url.trim().trim_end_matches('/').to_string();
    let version_override = opts
        .version_override
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(SemVer::parse)
        .transpose()
        .map_err(|e| anyhow!(e))?;

    let mut ext_dirs = Vec::new();
    for entry in std::fs::read_dir(&opts.extensions_root)? {
        let entry = entry?;
        let p = entry.path();
        if !p.is_dir() {
            continue;
        }
        if !p.join("ragent-ext.toml").is_file() {
            continue;
        }
        if let Some(ref only_name) = opts.only {
            if p.file_name().and_then(|s| s.to_str()) != Some(only_name.as_str()) {
                continue;
            }
        }
        ext_dirs.push(p);
    }
    ext_dirs.sort();

    if let Some(ref only_name) = opts.only {
        if ext_dirs.is_empty() {
            bail!(
                "extension '{}' with ragent-ext.toml not found under '{}'",
                only_name,
                opts.extensions_root.display()
            );
        }
    }

    for ext_dir in ext_dirs {
        let manifest_path = ext_dir.join("ragent-ext.toml");
        let manifest_raw = std::fs::read_to_string(&manifest_path)?;
        let manifest: ExtensionManifest = toml::from_str(&manifest_raw)
            .with_context(|| format!("parse '{}'", manifest_path.display()))?;
        manifest.validate().map_err(|e| anyhow!(e))?;

        let name = manifest.package.name.clone();
        let version = version_override.unwrap_or(manifest.package.version);
        let wasm_rel = manifest.package.wasm_file.clone().unwrap_or_else(|| {
            format!("target/wasm32-wasip2/release/ragent_{name}_extension.wasm")
        });

        if !opts.skip_cargo {
            let cargo_manifest = ext_dir.join("Cargo.toml");
            let status = Command::new("cargo")
                .arg("build")
                .arg("--manifest-path")
                .arg(&cargo_manifest)
                .arg("--target")
                .arg("wasm32-wasip2")
                .arg("--release")
                .status()
                .with_context(|| {
                    format!("invoke cargo build for '{}'", cargo_manifest.display())
                })?;
            if !status.success() {
                bail!("cargo build failed for '{}'", cargo_manifest.display());
            }
        }

        let mut wasm_src = ext_dir.join(&wasm_rel);
        if !wasm_src.is_file() {
            if let Some(target_dir) = std::env::var_os("CARGO_TARGET_DIR") {
                if let Some(file_name) = Path::new(&wasm_rel).file_name() {
                    let alt = PathBuf::from(target_dir)
                        .join("wasm32-wasip2")
                        .join("release")
                        .join(file_name);
                    if alt.is_file() {
                        wasm_src = alt;
                    }
                }
            }
        }
        let wasm_bytes = std::fs::read(&wasm_src)
            .with_context(|| format!("read compiled wasm '{}'", wasm_src.display()))?;
        let mut hasher = Sha256::new();
        hasher.update(&wasm_bytes);
        let digest = format!("{:x}", hasher.finalize());
        let size_bytes = wasm_bytes.len() as u64;

        let blob_filename = format!("{name}-{version}.wasm");
        std::fs::write(blobs_dir.join(&blob_filename), &wasm_bytes)?;
        std::fs::write(
            blobs_dir.join(format!("{blob_filename}.sha256")),
            format!("{digest}  {blob_filename}\n"),
        )?;

        let pkg_json_path = packages_dir.join(format!("{name}.json"));
        let mut pkg_json: RegistryPackageJson = if pkg_json_path.is_file() {
            serde_json::from_str(&std::fs::read_to_string(&pkg_json_path)?)?
        } else {
            RegistryPackageJson {
                name: name.clone(),
                kind: manifest.package.kind,
                description: manifest.package.description.clone(),
                latest: version,
                versions: BTreeMap::new(),
            }
        };
        pkg_json.kind = manifest.package.kind;
        pkg_json.description = manifest.package.description.clone();

        let wasm_url = if opts.relative_urls || base_url.is_empty() {
            format!("blobs/{blob_filename}")
        } else {
            format!("{base_url}/blobs/{blob_filename}")
        };

        pkg_json.versions.insert(
            version.to_string(),
            RegistryPackageVersion {
                wit_version: manifest.package.wit_version.clone(),
                wasm_url,
                mirrors: Vec::new(),
                sha256: digest,
                size_bytes,
                yanked: false,
                defaults: manifest.defaults.clone(),
                config_schema: manifest.config_schema.clone(),
                security: manifest.security.clone(),
            },
        );

        let mut non_yanked = pkg_json
            .parsed_versions()
            .map_err(|e| anyhow!(e))?
            .into_iter()
            .filter(|(_, m)| !m.yanked)
            .map(|(v, _)| v)
            .collect::<Vec<_>>();
        if non_yanked.is_empty() {
            non_yanked = pkg_json
                .parsed_versions()
                .map_err(|e| anyhow!(e))?
                .into_iter()
                .map(|(v, _)| v)
                .collect();
        }
        let latest = non_yanked.into_iter().max().unwrap_or(version);
        pkg_json.latest = latest;
        std::fs::write(
            &pkg_json_path,
            format!("{}\n", serde_json::to_string_pretty(&pkg_json)?),
        )?;

        extensions_index.insert(
            name.clone(),
            RegistryExtensionSummary {
                latest,
                kind: manifest.package.kind,
                description: manifest.package.description,
                package_path: format!("packages/{name}.json"),
            },
        );
    }

    let mut repo_meta = repo_manifest.repo.clone();
    repo_meta.updated_at = Some(Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string());
    let index_payload = RegistryIndexJson {
        schema_version: repo_manifest.schema_version,
        repo: repo_meta,
        extensions: extensions_index,
    };
    std::fs::write(
        &index_path,
        format!("{}\n", serde_json::to_string_pretty(&index_payload)?),
    )?;

    let collection_index_url = if base_url.is_empty() {
        "index.json".to_string()
    } else {
        format!("{base_url}/index.json")
    };
    let collection = RepoCollectionSpec {
        schema_version: 1,
        repositories: vec![ExtensionRepoEntry {
            name: repo_manifest.repo.name,
            index_url: collection_index_url,
            enabled: true,
            allow: vec![],
            deny: vec![],
        }],
    };
    std::fs::write(
        opts.out_dir.join("collection.toml"),
        toml::to_string_pretty(&collection)?,
    )?;

    Ok(index_payload)
}

#[cfg(test)]
#[path = "ext_scaffold_tests.rs"]
mod tests;
