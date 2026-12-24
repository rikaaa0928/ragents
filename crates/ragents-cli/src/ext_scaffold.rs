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
mod tests {
    use super::*;

    #[test]
    fn test_ext_repo_init_scaffold_and_build_registry_roundtrip() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("my-repo");
        let repo_manifest_path = init_extension_repo(
            &root,
            "acme",
            "ACME extensions",
            Some("https://example.com/acme".to_string()),
            false,
        )
        .unwrap();
        assert!(repo_manifest_path.is_file());
        assert!(init_extension_repo(&root, "local", "", None, false).is_err());

        let tool_dir = scaffold_new_extension(
            &root,
            "hello_tool",
            ExtensionKind::SessionWasm,
            "0.1.0",
            "Hello scaffold tool",
        )
        .unwrap();
        assert!(tool_dir.join("Cargo.toml").is_file());
        assert!(tool_dir.join("ragent-ext.toml").is_file());
        assert!(tool_dir.join("wit/ragent-extension.wit").is_file());
        assert!(tool_dir.join("src/lib.rs").is_file());

        let tool_src = std::fs::read_to_string(tool_dir.join("src/lib.rs")).unwrap();
        assert!(tool_src.contains("exports::ragent::extension::lifecycle::Guest"));
        assert!(tool_src.contains("agent.prepare"));
        assert!(tool_src.contains("tools.call"));
        assert!(
            tool_src.contains("\"kind\": \"transform\"")
                || tool_src.contains("kind: \"transform\"")
        );

        let ic_dir = scaffold_new_extension(
            &root,
            "audit_guard",
            ExtensionKind::DaemonInterceptor,
            "0.2.0",
            "Audit interceptor",
        )
        .unwrap();
        let ic_src = std::fs::read_to_string(ic_dir.join("src/lib.rs")).unwrap();
        assert!(ic_src.contains("exports::ragent::extension::lifecycle::Guest"));
        assert!(ic_src.contains("EVALUATE_PERMISSION_HOOK: &str = \"evaluate_permission\""));
        assert!(ic_src.contains("\"decision\": \"abstain\""));

        // Verify metadata / hook payloads against real ragents-core & ragents-protocol types
        let tool_meta: ragents_core::hooks::protocol::ExtensionMetadata = serde_json::from_value(
            serde_json::json!({
                "id": "hello_tool",
                "version": "0.1.0",
                "subscriptions": [
                    { "hook": "agent.prepare", "kind": "transform", "priority": 100, "failure": "abort" },
                    { "hook": "tools.call", "kind": "action", "priority": 100, "failure": "abort" }
                ]
            }),
        )
        .unwrap();
        assert_eq!(tool_meta.subscriptions.len(), 2);

        let prep_res: ragents_core::hooks::protocol::HookResult = serde_json::from_value(
            serde_json::json!({
                "action": "continue",
                "payload": {
                    "tools": [{
                        "enabled": true,
                        "concurrency_safe": true,
                        "name": "hello_tool_echo",
                        "description": "Echo",
                        "parameters": { "type": "object", "properties": { "text": { "type": "string" } }, "required": ["text"] }
                    }]
                }
            }),
        )
        .unwrap();
        let prep_out: ragents_core::hooks::protocol::ExtensionPrepareOutput =
            serde_json::from_value(prep_res.payload.unwrap()).unwrap();
        assert_eq!(prep_out.tools.len(), 1);
        assert_eq!(prep_out.tools[0].definition.name, "hello_tool_echo");

        let ic_meta: ragents_core::hooks::protocol::ExtensionMetadata = serde_json::from_value(
            serde_json::json!({
                "id": "audit_guard",
                "version": "0.2.0",
                "subscriptions": [
                    { "hook": "evaluate_permission", "kind": "action", "priority": 100, "failure": "abort" }
                ]
            }),
        )
        .unwrap();
        assert_eq!(ic_meta.subscriptions[0].hook, "evaluate_permission");

        let ic_outcome: PermissionInterceptOutcome =
            serde_json::from_value(serde_json::json!({ "decision": "abstain" })).unwrap();
        assert!(matches!(ic_outcome, PermissionInterceptOutcome::Abstain));

        // Place mock compiled wasm files at manifest wasm_file paths and build 4-layer registry
        let tool_wasm =
            tool_dir.join("target/wasm32-wasip2/release/ragent_hello_tool_extension.wasm");
        let ic_wasm = ic_dir.join("target/wasm32-wasip2/release/ragent_audit_guard_extension.wasm");
        std::fs::create_dir_all(tool_wasm.parent().unwrap()).unwrap();
        std::fs::create_dir_all(ic_wasm.parent().unwrap()).unwrap();
        std::fs::write(&tool_wasm, b"mock-wasm-tool").unwrap();
        std::fs::write(&ic_wasm, b"mock-wasm-ic").unwrap();

        let dist = tmp.path().join("dist");
        let index = build_and_publish_registry(&BuildRegistryOptions {
            extensions_root: root,
            out_dir: dist.clone(),
            base_url: "https://acme.example.com/exts".to_string(),
            relative_urls: true,
            only: None,
            version_override: None,
            skip_cargo: true,
        })
        .unwrap();

        assert_eq!(index.repo.name, "acme");
        assert_eq!(index.extensions.len(), 2);
        assert_eq!(
            index.extensions["hello_tool"].latest,
            SemVer::parse("0.1.0").unwrap()
        );
        assert_eq!(
            index.extensions["audit_guard"].kind,
            ExtensionKind::DaemonInterceptor
        );
        assert!(dist.join("blobs/hello_tool-0.1.0.wasm.sha256").is_file());
        assert!(dist.join("collection.toml").is_file());

        let pkg_raw = std::fs::read_to_string(dist.join("packages/hello_tool.json")).unwrap();
        let pkg: RegistryPackageJson = serde_json::from_str(&pkg_raw).unwrap();
        assert_eq!(
            pkg.versions["0.1.0"].wasm_url,
            "blobs/hello_tool-0.1.0.wasm"
        );
    }

    #[tokio::test]
    async fn test_ext_scaffold_real_wasm_compile_and_runtime_invoke_if_target_installed() {
        let has_wasm_target = Command::new("rustup")
            .args(["target", "list", "--installed"])
            .output()
            .ok()
            .is_some_and(|o| {
                o.status.success()
                    && String::from_utf8_lossy(&o.stdout)
                        .lines()
                        .any(|l| l.trim() == "wasm32-wasip2")
            });
        if !has_wasm_target {
            eprintln!("skipping real wasm32-wasip2 scaffold compile test (target not installed)");
            return;
        }

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("real-repo");
        init_extension_repo(
            &root,
            "acme",
            "Real WASM scaffold test",
            Some("https://example.com/acme".to_string()),
            false,
        )
        .unwrap();
        scaffold_new_extension(
            &root,
            "hello_tool",
            ExtensionKind::SessionWasm,
            "0.1.0",
            "Hello tool",
        )
        .unwrap();
        scaffold_new_extension(
            &root,
            "audit_guard",
            ExtensionKind::DaemonInterceptor,
            "0.2.0",
            "Audit guard",
        )
        .unwrap();

        let dist = tmp.path().join("dist");
        let index = build_and_publish_registry(&BuildRegistryOptions {
            extensions_root: root,
            out_dir: dist.clone(),
            base_url: "https://example.com/acme".to_string(),
            relative_urls: true,
            only: None,
            version_override: None,
            skip_cargo: false,
        })
        .unwrap();
        assert_eq!(index.extensions.len(), 2);

        // Load and execute the compiled SessionWasm component via ragents-core WasmPlugin
        let work_dir = tmp.path().join("work");
        std::fs::create_dir_all(&work_dir).unwrap();
        let plugin = ragents_core::hooks::runtime::WasmPlugin::load_from_file_with_workspace(
            "hello_tool",
            &dist.join("blobs/hello_tool-0.1.0.wasm"),
            &work_dir,
            &[],
        )
        .await
        .unwrap();
        assert_eq!(plugin.metadata().id, "hello_tool");
        assert_eq!(plugin.metadata().subscriptions.len(), 2);
        plugin.initialize(&serde_json::json!({})).await.unwrap();

        let prep_raw = plugin
            .invoke(&ragents_core::hooks::protocol::HookRequest {
                hook: ragents_core::hooks::protocol::HOOK_AGENT_PREPARE.to_string(),
                protocol_version: 1,
                invocation_id: 1,
                iteration: None,
                payload: serde_json::json!({}),
            })
            .await
            .unwrap();
        let prep_res: ragents_core::hooks::protocol::HookResult =
            serde_json::from_value(prep_raw).unwrap();
        assert_eq!(
            prep_res.action,
            ragents_core::hooks::protocol::HookAction::Continue
        );
        let prep_out: ragents_core::hooks::protocol::ExtensionPrepareOutput =
            serde_json::from_value(prep_res.payload.unwrap()).unwrap();
        assert_eq!(prep_out.tools.len(), 1);
        assert_eq!(prep_out.tools[0].definition.name, "hello_tool_echo");

        let call_raw = plugin
            .invoke(&ragents_core::hooks::protocol::HookRequest {
                hook: ragents_core::hooks::protocol::HOOK_TOOLS_CALL.to_string(),
                protocol_version: 1,
                invocation_id: 2,
                iteration: None,
                payload: serde_json::json!({
                    "call_id": "call_1",
                    "tool_id": "hello_tool_echo",
                    "name": "hello_tool_echo",
                    "arguments": { "text": "hello-scaffold" }
                }),
            })
            .await
            .unwrap();
        let call_res: ragents_core::hooks::protocol::HookResult =
            serde_json::from_value(call_raw).unwrap();
        let call_payload = call_res.payload.unwrap();
        assert_eq!(call_payload["success"], serde_json::json!(true));
        assert_eq!(call_payload["output"], serde_json::json!("hello-scaffold"));
        assert!(call_payload["error"].is_null());
        plugin.shutdown().await.unwrap();

        // Load and execute the compiled DaemonInterceptor component via ControlPluginRunner
        let runner = ragents_core::control_plugin::ControlPluginRunner::new();
        let ic_res = runner
            .invoke(
                "audit_guard",
                &ragents_protocol::ExtensionDriverConfig::Wasm {
                    path: dist.join("blobs/audit_guard-0.2.0.wasm"),
                    allowed_dirs: vec![],
                },
                5_000,
                &ragents_protocol::ControlHookInvocation {
                    hook_name: "evaluate_permission".to_string(),
                    plugin_config: serde_json::json!({}),
                    payload: serde_json::json!({
                        "node_id": "node-1",
                        "session_id": "sess-1",
                        "activation_id": "act-1",
                        "extension_id": "shell",
                        "capability": { "type": "file_read", "path": "/tmp/foo" }
                    }),
                },
            )
            .await
            .unwrap();
        assert!(ic_res.ok);
        let outcome: PermissionInterceptOutcome = serde_json::from_value(ic_res.output).unwrap();
        assert!(matches!(outcome, PermissionInterceptOutcome::Abstain));
    }
}
