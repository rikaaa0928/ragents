use crate::extensions::{DaemonHookKind, ExtensionFailPolicy};
use crate::resources::{default_true, empty_json_object, ProtocolValidationError};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::PathBuf;

pub const DEFAULT_EXTENSION_REPO: &str = "default";
pub const LOCAL_DEV_EXTENSION_REPO: &str = "local";

pub fn is_valid_ext_component(s: &str) -> bool {
    if s.is_empty() || s.len() > 64 {
        return false;
    }
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !first.is_ascii_lowercase() && !first.is_ascii_digit() {
        return false;
    }
    chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
}

/// Docker-style canonical extension identifier: `<repo_name>:<ext_name>`.
///
/// Only when `repo == "default"` may the `<repo_name>:` prefix be omitted in user-facing strings
/// (e.g., `"shell"` is equivalent to `"default:shell"`). Any other repository must always carry
/// `<repo_name>:<ext_name>` (e.g., `"chatroom:browser"`). `repo == "local"` is reserved for
/// ephemeral local hot-debug extensions.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CanonicalExtensionId {
    pub repo: String,
    pub name: String,
}

impl CanonicalExtensionId {
    pub fn new(
        repo: impl Into<String>,
        name: impl Into<String>,
    ) -> Result<Self, ProtocolValidationError> {
        let repo = repo.into().trim().to_string();
        let name = name.into().trim().to_string();
        if !is_valid_ext_component(&repo) {
            return Err(ProtocolValidationError::InvalidExtensionId(format!(
                "invalid repository name '{repo}' (must match [a-z0-9][a-z0-9_-]*)"
            )));
        }
        if !is_valid_ext_component(&name) {
            return Err(ProtocolValidationError::InvalidExtensionId(format!(
                "invalid extension name '{name}' (must match [a-z0-9][a-z0-9_-]*)"
            )));
        }
        Ok(Self { repo, name })
    }

    pub fn default_repo(name: impl Into<String>) -> Result<Self, ProtocolValidationError> {
        Self::new(DEFAULT_EXTENSION_REPO, name)
    }

    pub fn local_dev(name: impl Into<String>) -> Result<Self, ProtocolValidationError> {
        Self::new(LOCAL_DEV_EXTENSION_REPO, name)
    }

    pub fn parse(raw: &str) -> Result<Self, ProtocolValidationError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(ProtocolValidationError::InvalidExtensionId(
                "extension id cannot be empty".to_string(),
            ));
        }
        if trimmed.contains('@') {
            return Err(ProtocolValidationError::InvalidExtensionId(format!(
                "extension id '{trimmed}' must not contain '@'"
            )));
        }
        match trimmed.split_once(':') {
            Some((repo, name)) => {
                if name.contains(':') {
                    return Err(ProtocolValidationError::InvalidExtensionId(format!(
                        "extension id '{trimmed}' contains multiple ':' separators"
                    )));
                }
                Self::new(repo, name)
            }
            None => Self::new(DEFAULT_EXTENSION_REPO, trimmed),
        }
    }

    /// Parses `<ext_ref>[@<version_req>]`.
    pub fn parse_with_version(
        raw: &str,
    ) -> Result<(Self, Option<ExtensionVersionReq>), ProtocolValidationError> {
        let trimmed = raw.trim();
        if let Some((id_part, ver_part)) = trimmed.split_once('@') {
            let id = Self::parse(id_part)?;
            let req = ExtensionVersionReq::parse(ver_part)?;
            Ok((id, Some(req)))
        } else {
            Ok((Self::parse(trimmed)?, None))
        }
    }

    pub fn is_default_repo(&self) -> bool {
        self.repo == DEFAULT_EXTENSION_REPO
    }

    pub fn is_local_dev(&self) -> bool {
        self.repo == LOCAL_DEV_EXTENSION_REPO
    }

    /// Always returns `<repo>:<name>` even when `repo == "default"`.
    pub fn canonical_full(&self) -> String {
        format!("{}:{}", self.repo, self.name)
    }

    /// Omits `default:` when `repo == "default"`, matching Docker image naming.
    pub fn display_name(&self) -> String {
        if self.is_default_repo() {
            self.name.clone()
        } else {
            self.canonical_full()
        }
    }
}

impl fmt::Display for CanonicalExtensionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.display_name())
    }
}

impl Serialize for CanonicalExtensionId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.display_name())
    }
}

impl<'de> Deserialize<'de> for CanonicalExtensionId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Self::parse(&s).map_err(serde::de::Error::custom)
    }
}

/// Go-style `x.y.z` semantic version where identical major version `x` guarantees forward
/// compatibility (no breaking changes).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SemVer {
    pub major: u64,
    pub minor: u64,
    pub patch: u64,
}

impl SemVer {
    pub fn parse(raw: &str) -> Result<Self, ProtocolValidationError> {
        let trimmed = raw.trim();
        let trimmed = trimmed.strip_prefix('v').unwrap_or(trimmed);
        let mut parts = trimmed.split('.');
        let (Some(maj), Some(min), Some(pat), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(ProtocolValidationError::InvalidExtensionVersion(format!(
                "version '{raw}' must strictly follow x.y.z format"
            )));
        };
        let parse_num = |p: &str| -> Result<u64, ProtocolValidationError> {
            if p.is_empty() || (p.len() > 1 && p.starts_with('0')) {
                return Err(ProtocolValidationError::InvalidExtensionVersion(format!(
                    "invalid numeric segment '{p}' in version '{raw}'"
                )));
            }
            p.parse::<u64>().map_err(|_| {
                ProtocolValidationError::InvalidExtensionVersion(format!(
                    "invalid numeric segment '{p}' in version '{raw}'"
                ))
            })
        };
        Ok(Self {
            major: parse_num(maj)?,
            minor: parse_num(min)?,
            patch: parse_num(pat)?,
        })
    }

    pub fn is_compatible_upgrade_from(&self, current: &Self) -> bool {
        self.major == current.major && self >= current
    }
}

impl fmt::Display for SemVer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}.{}", self.major, self.minor, self.patch)
    }
}

impl Serialize for SemVer {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for SemVer {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Self::parse(&s).map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExtensionVersionReq {
    Latest,
    Major(u64),
    Exact(SemVer),
}

impl ExtensionVersionReq {
    pub fn parse(raw: &str) -> Result<Self, ProtocolValidationError> {
        let trimmed = raw.trim();
        if trimmed.eq_ignore_ascii_case("latest") {
            return Ok(Self::Latest);
        }
        let no_prefix = trimmed
            .strip_prefix('^')
            .or_else(|| trimmed.strip_prefix('v'))
            .unwrap_or(trimmed);
        if let Some(maj_str) = no_prefix.strip_suffix(".x") {
            let maj = maj_str.parse::<u64>().map_err(|_| {
                ProtocolValidationError::InvalidExtensionVersion(format!(
                    "invalid major version selector '{raw}'"
                ))
            })?;
            return Ok(Self::Major(maj));
        }
        if !no_prefix.contains('.') {
            let maj = no_prefix.parse::<u64>().map_err(|_| {
                ProtocolValidationError::InvalidExtensionVersion(format!(
                    "invalid version selector '{raw}'"
                ))
            })?;
            return Ok(Self::Major(maj));
        }
        Ok(Self::Exact(SemVer::parse(no_prefix)?))
    }

    pub fn as_track_string(&self) -> String {
        match self {
            Self::Latest => "latest".to_string(),
            Self::Major(m) => format!("{m}.x"),
            Self::Exact(v) => v.to_string(),
        }
    }
}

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

fn default_wit_version() -> String {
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

// ============================================================================
// 3-Tier Cluster / Node / Session Extension & Interceptor Specs (API-Server SSOT)
// ============================================================================

/// Tier 1 (Cluster-wide full definition, version-pinned before persistence).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterExtensionSpec {
    pub id: CanonicalExtensionId,
    #[serde(default)]
    pub kind: ExtensionKind,
    pub version: SemVer,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_track: Option<String>,
    pub wasm_url: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mirrors: Vec<String>,
    pub sha256: String,
    #[serde(default = "default_wit_version")]
    pub wit_version: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "empty_json_object")]
    pub config: serde_json::Value,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_dirs: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub filter_env: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "driver", rename_all = "snake_case")]
pub enum ClusterInterceptorDriver {
    Wasm {
        extension_id: CanonicalExtensionId,
        version: SemVer,
        wasm_url: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        mirrors: Vec<String>,
        sha256: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        allowed_dirs: Vec<PathBuf>,
    },
    Webhook {
        endpoint: String,
    },
}

/// Tier 1 / Tier 2 Interceptor specification stored centrally on `api-server`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterInterceptorSpec {
    pub id: String,
    #[serde(flatten)]
    pub driver: ClusterInterceptorDriver,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hooks: Vec<DaemonHookKind>,
    #[serde(default = "default_interceptor_priority")]
    pub priority: i32,
    #[serde(default = "default_interceptor_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default)]
    pub fail_policy: ExtensionFailPolicy,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "empty_json_object")]
    pub config: serde_json::Value,
}

fn default_interceptor_priority() -> i32 {
    100
}

fn default_interceptor_timeout_ms() -> u64 {
    2000
}

/// Tier 2 (Node-level incremental override stored in `NodeSpec` on `api-server`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeExtensionOverride {
    pub id: CanonicalExtensionId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_patch: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_allowed_dirs: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_filter_env: Vec<String>,
}

/// Tier 2 (Node-level interceptor override stored in `NodeSpec` on `api-server`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeInterceptorOverride {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_patch: Option<serde_json::Value>,
}

/// Ephemeral local hot-debug extension directory attached by an administrator/developer
/// on a `NodeSpec` or pinned `SessionSpec`. Never exposed to or editable by agents.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LocalDevExtensionSpec {
    pub id: CanonicalExtensionId,
    pub dir: PathBuf,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "empty_json_object")]
    pub config: serde_json::Value,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_dirs: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub filter_env: Vec<String>,
}

impl LocalDevExtensionSpec {
    pub fn validate(&self) -> Result<(), ProtocolValidationError> {
        if !self.id.is_local_dev() {
            return Err(ProtocolValidationError::InvalidExtensionId(format!(
                "local dev extension '{}' must use 'local:<name>'",
                self.id
            )));
        }
        if self.dir.as_os_str().is_empty() {
            return Err(ProtocolValidationError::InvalidExtensionId(format!(
                "local dev extension '{}' directory cannot be empty",
                self.id
            )));
        }
        Ok(())
    }
}

/// Tier 3 (Session/Agent incremental override stored in `SessionSpec`).
/// Physically excludes `path`, `allowed_dirs`, `filter_env`, `interceptors`, and `permissions`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionExtensionOverride {
    pub id: CanonicalExtensionId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_patch: Option<serde_json::Value>,
}

impl SessionExtensionOverride {
    pub fn new(id: CanonicalExtensionId) -> Self {
        Self {
            id,
            enabled: None,
            config_patch: None,
        }
    }

    pub fn with_enabled(mut self, enabled: bool) -> Self {
        self.enabled = Some(enabled);
        self
    }

    pub fn with_config_patch(mut self, patch: serde_json::Value) -> Self {
        self.config_patch = Some(patch);
        self
    }
}

// ============================================================================
// Merged Activation / Tunnel Artifacts & Node Cache Status
// ============================================================================

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ExtensionArtifactSource {
    Remote {
        version: SemVer,
        wasm_url: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        mirrors: Vec<String>,
        sha256: String,
    },
    LocalDev {
        dir: PathBuf,
    },
}

/// Real-time merged extension specification computed by `api-server` and dispatched in
/// `DispatchActivation` to `ragents-daemon`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EffectiveExtensionSpec {
    pub id: CanonicalExtensionId,
    pub source: ExtensionArtifactSource,
    pub enabled: bool,
    #[serde(default = "empty_json_object")]
    pub config: serde_json::Value,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_dirs: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub filter_env: Vec<String>,
}

/// Artifact reference pushed to `ragents-daemon` for background pre-download and cache GC.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedExtensionArtifact {
    pub id: CanonicalExtensionId,
    #[serde(default)]
    pub kind: ExtensionKind,
    pub version: SemVer,
    pub wasm_url: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mirrors: Vec<String>,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResolvedInterceptorSpec {
    pub id: String,
    #[serde(flatten)]
    pub driver: ClusterInterceptorDriver,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hooks: Vec<DaemonHookKind>,
    pub priority: i32,
    pub timeout_ms: u64,
    pub fail_policy: ExtensionFailPolicy,
    pub enabled: bool,
    #[serde(default = "empty_json_object")]
    pub config: serde_json::Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeExtensionState {
    Ready,
    Downloading,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeExtensionStatus {
    pub id: CanonicalExtensionId,
    pub version: String,
    pub sha256: String,
    pub state: NodeExtensionState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Public sanitized view of a cluster extension returned by `GET /api/v1/extensions`
/// (omits privileged `allowed_dirs` / `filter_env`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterExtensionPublicInfo {
    pub id: CanonicalExtensionId,
    pub kind: ExtensionKind,
    pub version: SemVer,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_track: Option<String>,
    pub enabled: bool,
    #[serde(default = "empty_json_object")]
    pub config: serde_json::Value,
}

// ============================================================================
// RFC 7396 JSON Merge Patch & 3-Tier Merging / Validation Engine
// ============================================================================

/// Applies an RFC 7396 JSON Merge Patch onto `target`.
pub fn json_merge_patch(target: &mut serde_json::Value, patch: &serde_json::Value) {
    match patch {
        serde_json::Value::Object(patch_map) => {
            if !target.is_object() {
                *target = serde_json::Value::Object(serde_json::Map::new());
            }
            if let Some(target_map) = target.as_object_mut() {
                for (k, v) in patch_map {
                    if v.is_null() {
                        target_map.remove(k);
                    } else {
                        let entry = target_map
                            .entry(k.clone())
                            .or_insert(serde_json::Value::Null);
                        json_merge_patch(entry, v);
                    }
                }
            }
        }
        other => {
            *target = other.clone();
        }
    }
}

#[derive(Debug, Clone)]
struct BaseMergedExtension {
    spec: ClusterExtensionSpec,
}

fn build_cluster_plus_node_extensions(
    cluster: &[ClusterExtensionSpec],
    node_extra: &[ClusterExtensionSpec],
    node_overrides: &[NodeExtensionOverride],
) -> Vec<BaseMergedExtension> {
    let mut entries: Vec<BaseMergedExtension> = cluster
        .iter()
        .cloned()
        .map(|spec| BaseMergedExtension { spec })
        .collect();

    for extra in node_extra {
        if let Some(existing) = entries.iter_mut().find(|e| e.spec.id == extra.id) {
            existing.spec = extra.clone();
        } else {
            entries.push(BaseMergedExtension {
                spec: extra.clone(),
            });
        }
    }

    for ov in node_overrides {
        let Some(entry) = entries.iter_mut().find(|e| e.spec.id == ov.id) else {
            continue;
        };
        if let Some(en) = ov.enabled {
            entry.spec.enabled = en;
        }
        if let Some(ref patch) = ov.config_patch {
            json_merge_patch(&mut entry.spec.config, patch);
        }
        for d in &ov.extra_allowed_dirs {
            if !entry.spec.allowed_dirs.contains(d) {
                entry.spec.allowed_dirs.push(d.clone());
            }
        }
        for e in &ov.extra_filter_env {
            if !entry.spec.filter_env.contains(e) {
                entry.spec.filter_env.push(e.clone());
            }
        }
    }

    entries
}

/// Validates session-level (`SessionExtensionOverride`) entries:
/// 1) rejects duplicate extension IDs;
/// 2) rejects unknown extension IDs not installed on the cluster or target node.
pub fn validate_session_extension_overrides(
    cluster: &[ClusterExtensionSpec],
    node_extra: &[ClusterExtensionSpec],
    session_overrides: &[SessionExtensionOverride],
) -> Result<(), ProtocolValidationError> {
    let mut seen = BTreeSet::new();

    for ov in session_overrides {
        if !seen.insert(ov.id.clone()) {
            return Err(ProtocolValidationError::InvalidExtensionId(format!(
                "duplicate session extension override '{}'",
                ov.id
            )));
        }
        let exists =
            cluster.iter().any(|e| e.id == ov.id) || node_extra.iter().any(|e| e.id == ov.id);
        if !exists {
            return Err(ProtocolValidationError::UnknownExtension(ov.id.to_string()));
        }
    }
    Ok(())
}

/// Merges Cluster (Tier 1) + Node (Tier 2) + Session (Tier 3) extensions + LocalDev debug extensions
/// for a single `Activation`.
#[allow(clippy::too_many_arguments)]
pub fn merge_extensions_for_activation(
    cluster: &[ClusterExtensionSpec],
    node_extra: &[ClusterExtensionSpec],
    node_overrides: &[NodeExtensionOverride],
    session_overrides: &[SessionExtensionOverride],
    node_local_dev: &[LocalDevExtensionSpec],
    session_local_dev: &[LocalDevExtensionSpec],
) -> Vec<EffectiveExtensionSpec> {
    let mut entries = build_cluster_plus_node_extensions(cluster, node_extra, node_overrides);

    for ov in session_overrides {
        let Some(entry) = entries.iter_mut().find(|e| e.spec.id == ov.id) else {
            continue;
        };
        if let Some(en) = ov.enabled {
            entry.spec.enabled = en;
        }
        if let Some(ref patch) = ov.config_patch {
            json_merge_patch(&mut entry.spec.config, patch);
        }
    }

    let mut out: Vec<EffectiveExtensionSpec> = entries
        .into_iter()
        .map(|e| EffectiveExtensionSpec {
            id: e.spec.id,
            source: ExtensionArtifactSource::Remote {
                version: e.spec.version,
                wasm_url: e.spec.wasm_url,
                mirrors: e.spec.mirrors,
                sha256: e.spec.sha256,
            },
            enabled: e.spec.enabled,
            config: e.spec.config,
            allowed_dirs: e.spec.allowed_dirs,
            filter_env: e.spec.filter_env,
        })
        .collect();

    for dev in node_local_dev.iter().chain(session_local_dev.iter()) {
        let spec = EffectiveExtensionSpec {
            id: dev.id.clone(),
            source: ExtensionArtifactSource::LocalDev {
                dir: dev.dir.clone(),
            },
            enabled: dev.enabled,
            config: dev.config.clone(),
            allowed_dirs: dev.allowed_dirs.clone(),
            filter_env: dev.filter_env.clone(),
        };
        if let Some(existing) = out.iter_mut().find(|e| e.id == spec.id) {
            *existing = spec;
        } else {
            out.push(spec);
        }
    }

    out
}

/// Merges Cluster (Tier 1) + Node (Tier 2) interceptors for node registration.
/// Session/Agent layer is intentionally excluded from interceptors.
pub fn merge_interceptors_for_node(
    cluster: &[ClusterInterceptorSpec],
    node_extra: &[ClusterInterceptorSpec],
    node_overrides: &[NodeInterceptorOverride],
) -> Vec<ResolvedInterceptorSpec> {
    let mut list: Vec<ClusterInterceptorSpec> = cluster.to_vec();
    for extra in node_extra {
        if let Some(existing) = list.iter_mut().find(|i| i.id == extra.id) {
            *existing = extra.clone();
        } else {
            list.push(extra.clone());
        }
    }
    for ov in node_overrides {
        if let Some(item) = list.iter_mut().find(|i| i.id == ov.id) {
            if let Some(en) = ov.enabled {
                item.enabled = en;
            }
            if let Some(ref patch) = ov.config_patch {
                json_merge_patch(&mut item.config, patch);
            }
        }
    }
    let mut resolved: Vec<ResolvedInterceptorSpec> = list
        .into_iter()
        .filter(|i| i.enabled)
        .map(|i| ResolvedInterceptorSpec {
            id: i.id,
            driver: i.driver,
            hooks: i.hooks,
            priority: i.priority,
            timeout_ms: i.timeout_ms,
            fail_policy: i.fail_policy,
            enabled: i.enabled,
            config: i.config,
        })
        .collect();
    resolved.sort_by_key(|i| i.priority);
    resolved
}
