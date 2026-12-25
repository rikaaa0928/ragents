pub mod activation;
pub mod cluster;
pub mod extension_registry;
pub mod node;
pub mod policy;
pub mod process;
pub mod queue;
pub mod session;
pub mod taints;

pub use activation::*;
pub use cluster::*;
pub use extension_registry::*;
pub use node::*;
pub use policy::*;
pub use process::*;
pub use queue::*;
pub use session::*;
pub use taints::*;

use crate::ids::*;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use thiserror::Error;

pub mod double_option {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn deserialize<'de, T, D>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
    where
        T: Deserialize<'de>,
        D: Deserializer<'de>,
    {
        Deserialize::deserialize(deserializer).map(Some)
    }

    pub fn serialize<T, S>(value: &Option<Option<T>>, serializer: S) -> Result<S::Ok, S::Error>
    where
        T: Serialize,
        S: Serializer,
    {
        match value {
            Some(Some(v)) => v.serialize(serializer),
            Some(None) => serializer.serialize_none(),
            None => serializer.serialize_none(),
        }
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ProtocolValidationError {
    #[error("invalid identifier: {0}")]
    InvalidIdentifier(String),
    #[error(
        "pinned scheduling requires non-empty node_id and absolute workspace_path, got path: {0}"
    )]
    InvalidPinnedWorkspace(String),
    #[error("session source range invalid: from {from} > through {through}")]
    InvalidSourceRange { from: u64, through: u64 },
    #[error("activation input items cannot be empty")]
    EmptyActivationInput,
    #[error("model name cannot be empty when specified")]
    EmptyModelName,
    #[error(
        "workspace_path '{workspace_path}' is not under any allowed workspace directory on node '{node_id}' (allowed: {allowed:?})"
    )]
    DisallowedWorkspacePath {
        node_id: String,
        workspace_path: String,
        allowed: Vec<String>,
    },
    #[error("disallowed permission decision: {0}")]
    DisallowedPermissionDecision(String),
    #[error("invalid taint: {0}")]
    InvalidTaint(String),
    #[error("invalid toleration: {0}")]
    InvalidToleration(String),
    #[error("invalid extension id: {0}")]
    InvalidExtensionId(String),
    #[error("invalid extension version: {0}")]
    InvalidExtensionVersion(String),
    #[error("unknown extension: {0}")]
    UnknownExtension(String),
    #[error("invalid cluster model configuration: {0}")]
    InvalidClusterModel(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutorMode {
    #[default]
    Subprocess,
    InProcess,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectMeta {
    pub id: String,
    pub generation: Generation,
    pub resource_version: ResourceVersion,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(default)]
    pub annotations: BTreeMap<String, String>,
}

impl ObjectMeta {
    pub fn new(id: impl Into<String>, rv: ResourceVersion) -> Self {
        let now = Utc::now();
        Self {
            id: id.into(),
            generation: Generation::new(1),
            resource_version: rv,
            created_at: now,
            updated_at: now,
            labels: BTreeMap::new(),
            annotations: BTreeMap::new(),
        }
    }

    pub fn apply_patch(&mut self, patch: MetadataPatch) -> bool {
        let mut changed = false;
        if let Some(labels) = patch.labels {
            if self.labels != labels {
                self.labels = labels;
                changed = true;
            }
        }
        if let Some(annotations) = patch.annotations {
            if self.annotations != annotations {
                self.annotations = annotations;
                changed = true;
            }
        }
        changed
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateMetadata {
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(default)]
    pub annotations: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataPatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub labels: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub annotations: Option<BTreeMap<String, String>>,
}

impl MetadataPatch {
    pub fn is_empty(&self) -> bool {
        self.labels.is_none() && self.annotations.is_none()
    }
}

pub(crate) fn default_true() -> bool {
    true
}

pub(crate) fn empty_json_object() -> serde_json::Value {
    serde_json::Value::Object(serde_json::Map::new())
}
