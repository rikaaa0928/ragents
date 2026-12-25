use crate::resources::ProtocolValidationError;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;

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
