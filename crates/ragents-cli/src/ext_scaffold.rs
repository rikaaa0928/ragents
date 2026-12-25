#[path = "ext_scaffold_templates.rs"]
mod templates;

use anyhow::{anyhow, bail, Context, Result};
use chrono::Utc;
use ragents_protocol::*;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::Command;
use templates::{render_extension_cargo_toml, render_extension_lib_rs, WIT_EXTENSION_CONTRACT};

#[derive(Debug, Clone, Default)]
pub struct BuildRegistryOptions {
    pub extensions_root: PathBuf,
    pub out_dir: PathBuf,
    pub base_url: String,
    pub relative_urls: bool,
    pub wasm_base_url: Option<String>,
    pub artifacts_dir: Option<PathBuf>,
    pub stage_only: bool,
    pub copy_blobs: bool,
    pub prune_unreferenced_blobs: bool,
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
    std::fs::write(
        ext_dir.join("Cargo.toml"),
        render_extension_cargo_toml(&pkg_name, version),
    )?;
    std::fs::write(
        ext_dir.join("src/lib.rs"),
        render_extension_lib_rs(clean_name, &version.to_string(), kind),
    )?;

    Ok(ext_dir)
}

fn prune_unreferenced_blobs_in_dir(
    out_dir: &Path,
    base_url: &str,
    extra_keep: &HashSet<String>,
) -> Result<usize> {
    let blobs_dir = out_dir.join("blobs");
    if !blobs_dir.is_dir() {
        return Ok(0);
    }
    let packages_dir = out_dir.join("packages");
    let abs_prefix = if base_url.is_empty() {
        String::new()
    } else {
        format!("{base_url}/blobs/")
    };
    let mut referenced = extra_keep.clone();
    if packages_dir.is_dir() {
        for entry in std::fs::read_dir(&packages_dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) != Some("json") {
                continue;
            }
            let raw = std::fs::read_to_string(&path)?;
            let pkg: RegistryPackageJson = serde_json::from_str(&raw)
                .with_context(|| format!("parse '{}'", path.display()))?;
            for meta in pkg.versions.values() {
                for raw_url in std::iter::once(meta.wasm_url.as_str())
                    .chain(meta.mirrors.iter().map(String::as_str))
                {
                    let url = raw_url.trim();
                    let rel = if let Some(rest) = url.strip_prefix("blobs/") {
                        rest
                    } else if !abs_prefix.is_empty() {
                        if let Some(rest) = url.strip_prefix(&abs_prefix) {
                            rest
                        } else {
                            continue;
                        }
                    } else {
                        continue;
                    };
                    if !rel.is_empty() && !rel.contains('/') && !rel.contains('\\') {
                        referenced.insert(rel.to_string());
                        referenced.insert(format!("{rel}.sha256"));
                    }
                }
            }
        }
    }

    let mut removed = 0usize;
    for entry in std::fs::read_dir(&blobs_dir)? {
        let entry = entry?;
        let p = entry.path();
        if !p.is_file() {
            continue;
        }
        let Some(name) = p.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if !referenced.contains(name) {
            std::fs::remove_file(&p)?;
            removed += 1;
        }
    }
    if std::fs::read_dir(&blobs_dir)?.next().is_none() {
        std::fs::remove_dir(&blobs_dir)?;
    }
    Ok(removed)
}

pub fn build_and_publish_registry(opts: &BuildRegistryOptions) -> Result<RegistryIndexJson> {
    let wasm_base_url = opts
        .wasm_base_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.trim_end_matches('/').to_string());
    if opts.relative_urls && wasm_base_url.is_some() {
        bail!("relative_urls cannot be combined with wasm_base_url");
    }
    if opts.stage_only && opts.artifacts_dir.is_none() {
        bail!("stage_only requires artifacts_dir");
    }

    let repo_toml_path = opts.extensions_root.join("ragents-repo.toml");
    let repo_raw = std::fs::read_to_string(&repo_toml_path)
        .with_context(|| format!("read '{}'", repo_toml_path.display()))?;
    let repo_manifest: ExtensionRepoManifest = toml::from_str(&repo_raw)
        .with_context(|| format!("parse '{}'", repo_toml_path.display()))?;
    repo_manifest.validate().map_err(|e| anyhow!(e))?;

    let base_url = opts.base_url.trim().trim_end_matches('/').to_string();
    if !opts.stage_only && !opts.relative_urls && wasm_base_url.is_none() && base_url.is_empty() {
        bail!("--absolute-urls (relative_urls = false) requires --base-url or --wasm-base-url");
    }
    let should_copy_blobs = !opts.stage_only && (opts.copy_blobs || wasm_base_url.is_none());

    if let Some(ref artifacts_dir) = opts.artifacts_dir {
        std::fs::create_dir_all(artifacts_dir)?;
    }

    let packages_dir = opts.out_dir.join("packages");
    let blobs_dir = opts.out_dir.join("blobs");
    let index_path = opts.out_dir.join("index.json");
    let mut extensions_index: BTreeMap<String, RegistryExtensionSummary> = BTreeMap::new();
    let mut copied_blobs: HashSet<String> = HashSet::new();
    if !opts.stage_only {
        std::fs::create_dir_all(&packages_dir)?;
        if should_copy_blobs {
            std::fs::create_dir_all(&blobs_dir)?;
        }
        if index_path.is_file() {
            let existing_raw = std::fs::read_to_string(&index_path)?;
            let existing: RegistryIndexJson = serde_json::from_str(&existing_raw)
                .with_context(|| format!("parse existing '{}'", index_path.display()))?;
            extensions_index = existing.extensions;
        }
    }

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
        if !p.is_dir() || !p.join("ragent-ext.toml").is_file() {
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
        let sha_line = format!("{digest}  {blob_filename}\n");
        if let Some(ref artifacts_dir) = opts.artifacts_dir {
            std::fs::write(artifacts_dir.join(&blob_filename), &wasm_bytes)?;
            std::fs::write(
                artifacts_dir.join(format!("{blob_filename}.sha256")),
                &sha_line,
            )?;
        }
        if opts.stage_only {
            extensions_index.insert(
                name.clone(),
                RegistryExtensionSummary {
                    latest: version,
                    kind: manifest.package.kind,
                    description: manifest.package.description,
                    package_path: format!("packages/{name}.json"),
                },
            );
            continue;
        }

        if should_copy_blobs {
            std::fs::write(blobs_dir.join(&blob_filename), &wasm_bytes)?;
            std::fs::write(blobs_dir.join(format!("{blob_filename}.sha256")), &sha_line)?;
            copied_blobs.insert(blob_filename.clone());
            copied_blobs.insert(format!("{blob_filename}.sha256"));
        }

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

        let wasm_url = if let Some(ref wbase) = wasm_base_url {
            format!("{wbase}/{blob_filename}")
        } else if opts.relative_urls || base_url.is_empty() {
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
        repo: repo_meta.clone(),
        extensions: extensions_index,
    };
    if opts.stage_only {
        return Ok(index_payload);
    }

    if opts.prune_unreferenced_blobs {
        let _ = prune_unreferenced_blobs_in_dir(&opts.out_dir, &base_url, &copied_blobs)?;
    }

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
            name: repo_meta.name,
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
