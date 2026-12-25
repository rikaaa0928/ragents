use super::id_version::{is_valid_ext_component, SemVer, LOCAL_DEV_EXTENSION_REPO};
use super::ExtensionVersionReq;
use crate::resources::{default_true, empty_json_object, ProtocolValidationError};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExtensionKind {
    #[default]
    SessionWasm,
    DaemonInterceptor,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct PermissionsHint {
    #[serde(default)]
    pub allowed_dirs: Vec<String>,
    #[serde(default)]
    pub http_hosts: Vec<String>,
    #[serde(default)]
    pub filter_env: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExtensionDefaults {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "empty_json_object")]
    pub config: serde_json::Value,
}

impl Default for ExtensionDefaults {
    fn default() -> Self {
        Self {
            enabled: true,
            config: empty_json_object(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ExtensionSecurityConfig {
    #[serde(default)]
    pub permissions_hint: PermissionsHint,
}

// ============================================================================
// Extension Source Manifests (ragent-ext.toml & ragents-repo.toml)
// ============================================================================

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtensionPackageMeta {
    pub name: String,
    pub version: SemVer,
    #[serde(default)]
    pub kind: ExtensionKind,
    #[serde(default = "default_wit_version")]
    pub wit_version: String,
    #[serde(default)]
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wasm_file: Option<String>,
}

pub(super) fn default_wit_version() -> String {
    "^1.0.0".to_string()
}

/// Package manifest placed inside each extension crate root (`ragent-ext.toml`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExtensionManifest {
    pub package: ExtensionPackageMeta,
    #[serde(default)]
    pub defaults: ExtensionDefaults,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_schema: Option<serde_json::Value>,
    #[serde(default)]
    pub security: ExtensionSecurityConfig,
}

impl ExtensionManifest {
    pub fn validate(&self) -> Result<(), ProtocolValidationError> {
        if !is_valid_ext_component(&self.package.name) {
            return Err(ProtocolValidationError::InvalidExtensionId(format!(
                "invalid extension package name '{}'",
                self.package.name
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtensionRepoMember {
    pub path: String,
}

/// Repository root manifest (`ragents-repo.toml`) listing repository metadata and extensions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtensionRepoManifest {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    pub repo: RegistryRepoMeta,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extensions: Vec<ExtensionRepoMember>,
}

impl ExtensionRepoManifest {
    pub fn validate(&self) -> Result<(), ProtocolValidationError> {
        if !is_valid_ext_component(&self.repo.name) {
            return Err(ProtocolValidationError::InvalidExtensionId(format!(
                "invalid repository name '{}'",
                self.repo.name
            )));
        }
        if self.repo.name == LOCAL_DEV_EXTENSION_REPO {
            return Err(ProtocolValidationError::InvalidExtensionId(
                "repository name 'local' is reserved for local hot-debugging".to_string(),
            ));
        }
        Ok(())
    }
}

// ============================================================================
// 4-Layer Static Registry Index Schemas
// ============================================================================

/// L4: Repository collection entry (supports renaming `name` when composing a collection,
/// plus optional `allow` / `deny` extension-name filter lists).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtensionRepoEntry {
    pub name: String,
    pub index_url: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Optional allowlist of extension package names (supports `*` and `?` wildcards).
    /// When non-empty, only matching packages from this repository are visible/installable.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allow: Vec<String>,
    /// Optional blocklist of extension package names (supports `*` and `?` wildcards).
    /// Takes precedence over `allow`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deny: Vec<String>,
}

fn is_valid_repo_filter_pattern(raw: &str) -> bool {
    !raw.is_empty()
        && raw.len() <= 64
        && raw.chars().all(|c| {
            c.is_ascii_lowercase()
                || c.is_ascii_digit()
                || c == '-'
                || c == '_'
                || c == '*'
                || c == '?'
        })
}

fn wildcard_matches(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let (mut star_idx, mut match_ti) = (None, 0usize);

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_idx = Some(pi);
            match_ti = ti;
            pi += 1;
        } else if let Some(si) = star_idx {
            pi = si + 1;
            match_ti += 1;
            ti = match_ti;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

impl ExtensionRepoEntry {
    pub fn validate(&self) -> Result<(), ProtocolValidationError> {
        if !is_valid_ext_component(&self.name) {
            return Err(ProtocolValidationError::InvalidExtensionId(format!(
                "invalid repository name '{}'",
                self.name
            )));
        }
        if self.name == LOCAL_DEV_EXTENSION_REPO {
            return Err(ProtocolValidationError::InvalidExtensionId(
                "repository name 'local' is reserved for local hot-debugging".to_string(),
            ));
        }
        if self.index_url.trim().is_empty() {
            return Err(ProtocolValidationError::InvalidExtensionId(format!(
                "repository '{}' index_url cannot be empty",
                self.name
            )));
        }
        for pat in &self.allow {
            if !is_valid_repo_filter_pattern(pat) {
                return Err(ProtocolValidationError::InvalidExtensionId(format!(
                    "repository '{}' invalid allow filter pattern '{}' (expected package name or wildcard matching [a-z0-9_-*?])",
                    self.name, pat
                )));
            }
        }
        for pat in &self.deny {
            if !is_valid_repo_filter_pattern(pat) {
                return Err(ProtocolValidationError::InvalidExtensionId(format!(
                    "repository '{}' invalid deny filter pattern '{}' (expected package name or wildcard matching [a-z0-9_-*?])",
                    self.name, pat
                )));
            }
        }
        Ok(())
    }

    /// Returns `true` when package `ext_name` in this repository passes the configured
    /// `deny` (highest priority) and `allow` (allowlist when non-empty) filters.
    pub fn allows_extension(&self, ext_name: &str) -> bool {
        if self.deny.iter().any(|p| wildcard_matches(p, ext_name)) {
            return false;
        }
        if self.allow.is_empty() {
            return true;
        }
        self.allow.iter().any(|p| wildcard_matches(p, ext_name))
    }
}

/// L4: Collection of static extension repositories (loaded from URL or local TOML/JSON file).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepoCollectionSpec {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    #[serde(default)]
    pub repositories: Vec<ExtensionRepoEntry>,
}

impl Default for RepoCollectionSpec {
    fn default() -> Self {
        Self {
            schema_version: 1,
            repositories: Vec::new(),
        }
    }
}

impl RepoCollectionSpec {
    pub fn validate(&self) -> Result<(), ProtocolValidationError> {
        let mut seen = BTreeSet::new();
        for repo in &self.repositories {
            repo.validate()?;
            if !seen.insert(repo.name.clone()) {
                return Err(ProtocolValidationError::InvalidExtensionId(format!(
                    "duplicate repository name '{}' in collection",
                    repo.name
                )));
            }
        }
        Ok(())
    }
}

fn default_schema_version() -> u32 {
    1
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegistryRepoMeta {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub homepage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegistryExtensionSummary {
    pub latest: SemVer,
    #[serde(default)]
    pub kind: ExtensionKind,
    #[serde(default)]
    pub description: String,
    pub package_path: String,
}

/// L3: Repository `index.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegistryIndexJson {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    pub repo: RegistryRepoMeta,
    #[serde(default)]
    pub extensions: BTreeMap<String, RegistryExtensionSummary>,
}

/// L2: Package version descriptor inside `packages/<name>.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RegistryPackageVersion {
    #[serde(default = "default_wit_version")]
    pub wit_version: String,
    /// L1: Direct download URL to the compiled `.wasm` component artifact.
    pub wasm_url: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mirrors: Vec<String>,
    pub sha256: String,
    #[serde(default)]
    pub size_bytes: u64,
    #[serde(default)]
    pub yanked: bool,
    #[serde(default)]
    pub defaults: ExtensionDefaults,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_schema: Option<serde_json::Value>,
    #[serde(default)]
    pub security: ExtensionSecurityConfig,
}

/// L2: `packages/<name>.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RegistryPackageJson {
    pub name: String,
    #[serde(default)]
    pub kind: ExtensionKind,
    #[serde(default)]
    pub description: String,
    pub latest: SemVer,
    #[serde(default)]
    pub versions: BTreeMap<String, RegistryPackageVersion>,
}

impl RegistryPackageJson {
    pub fn parsed_versions(
        &self,
    ) -> Result<Vec<(SemVer, &RegistryPackageVersion)>, ProtocolValidationError> {
        let mut out = Vec::with_capacity(self.versions.len());
        for (raw_ver, meta) in &self.versions {
            let sv = SemVer::parse(raw_ver)?;
            out.push((sv, meta));
        }
        out.sort_by_key(|a| a.0);
        Ok(out)
    }

    pub fn resolve(
        &self,
        req: &ExtensionVersionReq,
    ) -> Result<(SemVer, &RegistryPackageVersion), ProtocolValidationError> {
        let versions = self.parsed_versions()?;
        match req {
            ExtensionVersionReq::Latest => {
                if let Some((_, meta)) = versions
                    .iter()
                    .find(|(sv, m)| *sv == self.latest && !m.yanked)
                {
                    return Ok((self.latest, *meta));
                }
                versions
                    .into_iter()
                    .rev()
                    .find(|(_, m)| !m.yanked)
                    .ok_or_else(|| {
                        ProtocolValidationError::InvalidExtensionVersion(format!(
                            "extension '{}' has no non-yanked versions",
                            self.name
                        ))
                    })
            }
            ExtensionVersionReq::Major(major) => versions
                .into_iter()
                .rev()
                .find(|(sv, m)| sv.major == *major && !m.yanked)
                .ok_or_else(|| {
                    ProtocolValidationError::InvalidExtensionVersion(format!(
                        "extension '{}' has no non-yanked version with major {}",
                        self.name, major
                    ))
                }),
            ExtensionVersionReq::Exact(exact) => versions
                .into_iter()
                .find(|(sv, m)| sv == exact && !m.yanked)
                .ok_or_else(|| {
                    ProtocolValidationError::InvalidExtensionVersion(format!(
                        "extension '{}' version {} not found or yanked",
                        self.name, exact
                    ))
                }),
        }
    }

    /// Resolves an upgrade from `current`. By Go-style SemVer convention, `allow_major = None`
    /// stays within `current.major` (forward-compatible upgrades only).
    pub fn resolve_upgrade(
        &self,
        current: &SemVer,
        allow_major: Option<u64>,
        to_latest: bool,
    ) -> Result<(SemVer, &RegistryPackageVersion), ProtocolValidationError> {
        if to_latest {
            return self.resolve(&ExtensionVersionReq::Latest);
        }
        let target_major = allow_major.unwrap_or(current.major);
        let (candidate, meta) = self.resolve(&ExtensionVersionReq::Major(target_major))?;
        if allow_major.is_none() && !candidate.is_compatible_upgrade_from(current) {
            return Err(ProtocolValidationError::InvalidExtensionVersion(format!(
                "no compatible upgrade >= {current} under major {target_major} for '{}'",
                self.name
            )));
        }
        Ok((candidate, meta))
    }
}
