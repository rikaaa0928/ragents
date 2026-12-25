use super::{SqliteStore, StoreError};
use ragents_protocol::*;
use rusqlite::Connection;
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Deserialize)]
struct NodePhaseOnly {
    phase: NodePhase,
}

pub(super) fn validate_sha256_str(raw: &str) -> Result<(), StoreError> {
    let trimmed = raw.trim();
    if trimmed.len() != 64 || !trimmed.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(StoreError::Validation(
            ProtocolValidationError::InvalidExtensionId(format!(
                "invalid sha256 digest '{raw}' (expected 64 hex chars)"
            )),
        ));
    }
    Ok(())
}

pub(super) fn count_cluster_nodes_from_conn(conn: &Connection) -> Result<(u32, u32), StoreError> {
    let mut stmt = conn.prepare("SELECT status_json FROM nodes")?;
    let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
    let mut total = 0u32;
    let mut ready = 0u32;
    for row in rows {
        total = total.saturating_add(1);
        if let Ok(parsed) = serde_json::from_str::<NodePhaseOnly>(&row?) {
            if parsed.phase == NodePhase::Ready {
                ready = ready.saturating_add(1);
            }
        }
    }
    Ok((ready, total))
}

pub(super) fn validate_cluster_repositories(
    repos: &[ExtensionRepoEntry],
) -> Result<(), StoreError> {
    let coll = RepoCollectionSpec {
        schema_version: 1,
        repositories: repos.to_vec(),
    };
    coll.validate()?;
    Ok(())
}

pub(super) fn validate_cluster_extensions(exts: &[ClusterExtensionSpec]) -> Result<(), StoreError> {
    let mut seen = BTreeSet::new();
    for ext in exts {
        if ext.id.is_local_dev() {
            return Err(StoreError::Validation(
                ProtocolValidationError::InvalidExtensionId(
                    "cannot install 'local:' extension into cluster catalog".to_string(),
                ),
            ));
        }
        if ext.kind != ExtensionKind::SessionWasm {
            return Err(StoreError::Validation(
                ProtocolValidationError::InvalidExtensionId(format!(
                    "cluster extension '{}' must have kind 'session_wasm'",
                    ext.id
                )),
            ));
        }
        if !seen.insert(ext.id.canonical_full()) {
            return Err(StoreError::Validation(
                ProtocolValidationError::InvalidExtensionId(format!(
                    "duplicate cluster extension '{}'",
                    ext.id
                )),
            ));
        }
        if ext.wasm_url.trim().is_empty() {
            return Err(StoreError::Validation(
                ProtocolValidationError::InvalidExtensionId(format!(
                    "cluster extension '{}' requires non-empty wasm_url",
                    ext.id
                )),
            ));
        }
        validate_sha256_str(&ext.sha256)?;
    }
    Ok(())
}

pub(super) fn validate_cluster_interceptors(
    ics: &[ClusterInterceptorSpec],
) -> Result<(), StoreError> {
    let mut seen = BTreeSet::new();
    for ic in ics {
        let trimmed_id = ic.id.trim();
        if trimmed_id.is_empty() {
            return Err(StoreError::Validation(
                ProtocolValidationError::InvalidExtensionId(
                    "cluster interceptor id cannot be empty".to_string(),
                ),
            ));
        }
        if !seen.insert(trimmed_id.to_string()) {
            return Err(StoreError::Validation(
                ProtocolValidationError::InvalidExtensionId(format!(
                    "duplicate cluster interceptor '{}'",
                    ic.id
                )),
            ));
        }
        match &ic.driver {
            ClusterInterceptorDriver::Wasm {
                wasm_url, sha256, ..
            } => {
                if wasm_url.trim().is_empty() {
                    return Err(StoreError::Validation(
                        ProtocolValidationError::InvalidExtensionId(format!(
                            "cluster interceptor '{}' wasm_url cannot be empty",
                            ic.id
                        )),
                    ));
                }
                validate_sha256_str(sha256)?;
            }
            ClusterInterceptorDriver::Webhook { endpoint } => {
                if endpoint.trim().is_empty() {
                    return Err(StoreError::Validation(
                        ProtocolValidationError::InvalidExtensionId(format!(
                            "cluster interceptor '{}' webhook endpoint cannot be empty",
                            ic.id
                        )),
                    ));
                }
            }
        }
    }
    Ok(())
}

pub(super) fn validate_cluster_models(
    models: &BTreeMap<String, ClusterModelMutSpec>,
    spec: &ClusterSpec,
    discovered: &[DiscoveredClusterModelHint],
) -> Result<(), StoreError> {
    for (id, entry) in models {
        if id.trim().is_empty() {
            return Err(StoreError::Validation(
                ProtocolValidationError::InvalidClusterModel(
                    "model id cannot be empty".to_string(),
                ),
            ));
        }
        if let Some(ref pname) = entry.provider {
            let trimmed = pname.trim();
            let exists = !trimmed.is_empty()
                && spec
                    .providers
                    .iter()
                    .any(|p| p.name.as_deref().map(str::trim) == Some(trimmed));
            if !exists {
                return Err(StoreError::Validation(
                    ProtocolValidationError::InvalidClusterModel(format!(
                        "model '{id}' references unknown provider '{pname}'"
                    )),
                ));
            }
        } else if let Some(ref base_url) = entry.base_url {
            if base_url.trim().is_empty() {
                return Err(StoreError::Validation(
                    ProtocolValidationError::InvalidClusterModel(format!(
                        "model '{id}' base_url cannot be empty"
                    )),
                ));
            }
        } else if entry.enabled != Some(false) {
            let known_in_spec = spec.models.contains_key(id);
            let known_discovered = discovered.iter().any(|d| &d.id == id);
            if !known_in_spec && !known_discovered {
                return Err(StoreError::Validation(
                    ProtocolValidationError::InvalidClusterModel(format!(
                        "new model '{id}' requires 'provider' or 'base_url'"
                    )),
                ));
            }
        }
    }
    Ok(())
}

impl SqliteStore {
    pub(crate) fn sync_idle_session_cluster_prompts_in_tx(
        tx: &rusqlite::Transaction<'_>,
        new_cluster_prompt: &str,
    ) -> Result<(), StoreError> {
        let session_ids: Vec<String> = {
            let mut stmt = tx.prepare("SELECT session_id FROM sessions")?;
            let rows = stmt.query_map([], |r| r.get(0))?;
            let mut list = Vec::new();
            for r in rows {
                list.push(r?);
            }
            list
        };
        for sid_str in session_ids {
            let sid = SessionId::new(sid_str);
            if let Some(mut sess) = Self::load_session_in_tx(tx, &sid)? {
                if sess.status.phase == SessionPhase::Open
                    && sess.status.active_activation_id.is_none()
                {
                    if let Some(ref mut parts) = sess.status.latest_prompt_parts {
                        if parts.system_prompt != new_cluster_prompt {
                            parts.system_prompt = new_cluster_prompt.to_string();
                            Self::save_session_in_tx(tx, &mut sess)?;
                        }
                    }
                }
            }
        }
        Ok(())
    }
}
