use super::cluster_validation::{
    count_cluster_nodes_from_conn, validate_cluster_extensions, validate_cluster_interceptors,
    validate_cluster_models, validate_cluster_repositories,
};
use super::{ClusterModelSnapshot, ResourceRow, SqliteStore, StoreError};
use chrono::{DateTime, Utc};
use ragents_protocol::*;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Default)]
pub struct ClusterRuntimeState {
    pub discovered: Vec<DiscoveredClusterModelHint>,
    pub has_global_api_key: bool,
    pub last_models_refreshed_at: Option<DateTime<Utc>>,
    pub last_models_error: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ClusterPatchEffects {
    pub updated_nodes: Vec<Node>,
    pub ext_changed: bool,
    pub auto_discover_changed: bool,
}

impl SqliteStore {
    pub(crate) fn ensure_cluster_row_exists(
        conn: &Connection,
        initial_prompt: Option<String>,
    ) -> Result<Cluster, StoreError> {
        let existing = Self::load_cluster_from_conn(conn)?;
        if let Some(c) = existing {
            return Ok(c);
        }

        let spec = ClusterSpec {
            system_prompt: initial_prompt.unwrap_or_default(),
            ..Default::default()
        };
        let mut status = ClusterStatus::default();
        status.apply_merged_config(&spec, &ClusterMutSpec::default(), &[], false);
        let now = Utc::now();
        let meta = ObjectMeta {
            id: CLUSTER_RESOURCE_ID.to_string(),
            generation: Generation::new(1),
            resource_version: ResourceVersion::new(0),
            created_at: now,
            updated_at: now,
            labels: BTreeMap::new(),
            annotations: BTreeMap::new(),
        };
        let mut cluster = Cluster {
            metadata: meta,
            spec,
            mut_spec: ClusterMutSpec::default(),
            status,
        };
        conn.execute(
            "INSERT INTO cluster (
                cluster_id, generation, resource_version, created_at, updated_at,
                labels_json, annotations_json, spec_json, mut_spec_json, status_json
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                CLUSTER_RESOURCE_ID,
                cluster.metadata.generation.value() as i64,
                cluster.metadata.resource_version.value() as i64,
                cluster.metadata.created_at.to_rfc3339(),
                cluster.metadata.updated_at.to_rfc3339(),
                serde_json::to_string(&cluster.metadata.labels)?,
                serde_json::to_string(&cluster.metadata.annotations)?,
                serde_json::to_string(&cluster.spec)?,
                serde_json::to_string(&cluster.mut_spec)?,
                serde_json::to_string(&cluster.status)?,
            ],
        )?;
        let (ready, total) = count_cluster_nodes_from_conn(conn)?;
        cluster.status.ready_nodes = ready;
        cluster.status.total_nodes = total;
        Ok(cluster)
    }

    pub(crate) fn load_cluster_from_conn(conn: &Connection) -> Result<Option<Cluster>, StoreError> {
        let row = conn
            .query_row(
                "SELECT generation, resource_version, created_at, updated_at,
                        labels_json, annotations_json, spec_json, mut_spec_json, status_json
                 FROM cluster WHERE cluster_id = ?1",
                params![CLUSTER_RESOURCE_ID],
                |r| ResourceRow::from_row(r, 0),
            )
            .optional()?;
        match row {
            Some(r) => {
                let (metadata, spec, mut_spec, mut status): (
                    ObjectMeta,
                    ClusterSpec,
                    ClusterMutSpec,
                    ClusterStatus,
                ) = r.into_parts(CLUSTER_RESOURCE_ID.to_string())?;
                let (ready, total) = count_cluster_nodes_from_conn(conn)?;
                status.ready_nodes = ready;
                status.total_nodes = total;
                Ok(Some(Cluster {
                    metadata,
                    spec,
                    mut_spec,
                    status,
                }))
            }
            None => Ok(None),
        }
    }

    pub(crate) fn load_cluster_in_tx(tx: &Transaction<'_>) -> Result<Cluster, StoreError> {
        Self::load_cluster_from_conn(tx)?
            .ok_or_else(|| StoreError::NotFound("cluster singleton row missing".to_string()))
    }

    pub(crate) fn save_cluster_in_tx(
        tx: &Transaction<'_>,
        cluster: &mut Cluster,
    ) -> Result<(), StoreError> {
        let rv = Self::next_resource_version(tx)?;
        let now = Utc::now();
        cluster.metadata.resource_version = rv;
        cluster.metadata.updated_at = now;
        let (ready, total) = count_cluster_nodes_from_conn(tx)?;
        cluster.status.ready_nodes = ready;
        cluster.status.total_nodes = total;
        tx.execute(
            "UPDATE cluster SET
                generation = ?1,
                resource_version = ?2,
                updated_at = ?3,
                labels_json = ?4,
                annotations_json = ?5,
                spec_json = ?6,
                mut_spec_json = ?7,
                status_json = ?8
             WHERE cluster_id = ?9",
            params![
                cluster.metadata.generation.value() as i64,
                rv.value() as i64,
                now.to_rfc3339(),
                serde_json::to_string(&cluster.metadata.labels)?,
                serde_json::to_string(&cluster.metadata.annotations)?,
                serde_json::to_string(&cluster.spec)?,
                serde_json::to_string(&cluster.mut_spec)?,
                serde_json::to_string(&cluster.status)?,
                CLUSTER_RESOURCE_ID,
            ],
        )?;
        Ok(())
    }

    pub(crate) fn recompute_cluster_status_in_tx(
        tx: &Transaction<'_>,
        cluster: &mut Cluster,
        runtime: &ClusterRuntimeState,
    ) -> Result<ClusterModelSnapshot, StoreError> {
        let rev = Self::load_extension_revision_in_tx(tx)?;
        cluster.status.apply_merged_config(
            &cluster.spec,
            &cluster.mut_spec,
            &runtime.discovered,
            runtime.has_global_api_key,
        );
        cluster.status.extension_revision = rev;
        cluster.status.last_models_refreshed_at = runtime.last_models_refreshed_at;
        cluster.status.last_models_error = runtime.last_models_error.clone();
        Ok(ClusterModelSnapshot {
            default_model: cluster.status.effective_default_model.clone(),
            model_ids: cluster.status.active_model_ids(),
        })
    }

    pub fn clear_cluster_discovered(&self) {
        let mut guard = self
            .cluster_runtime
            .write()
            .expect("cluster_runtime rwlock poisoned");
        guard.discovered.clear();
        guard.last_models_error = None;
    }

    pub fn get_cluster(&self) -> Result<Cluster, StoreError> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        Self::load_cluster_from_conn(&conn)?
            .ok_or_else(|| StoreError::NotFound("cluster singleton row missing".to_string()))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn sync_cluster_catalog_spec(
        &self,
        system_prompt: String,
        auto_discover_models: bool,
        default_model: Option<String>,
        providers: Vec<ClusterProviderSpec>,
        models: BTreeMap<String, ClusterModelSpec>,
        lease_ttl_ms: u64,
        discovered: &[DiscoveredClusterModelHint],
        has_global_api_key: bool,
        last_models_refreshed_at: Option<DateTime<Utc>>,
        last_models_error: Option<String>,
    ) -> Result<(Cluster, Vec<Node>), StoreError> {
        let runtime = {
            let mut guard = self
                .cluster_runtime
                .write()
                .expect("cluster_runtime rwlock poisoned");
            guard.discovered = discovered.to_vec();
            guard.has_global_api_key = has_global_api_key;
            if last_models_refreshed_at.is_some() {
                guard.last_models_refreshed_at = last_models_refreshed_at;
            }
            guard.last_models_error = last_models_error;
            guard.clone()
        };

        let mut events_to_publish = Vec::new();
        let dispatches;
        let updated_nodes;
        let snap;
        let cluster = {
            let mut conn = self.conn.lock().expect("store mutex poisoned");
            let tx = conn.transaction()?;
            let mut cluster = Self::load_cluster_in_tx(&tx)?;
            let prev_prompt = cluster.status.effective_system_prompt.clone();

            cluster.spec.system_prompt = system_prompt;
            cluster.spec.auto_discover_models = auto_discover_models;
            cluster.spec.default_model = default_model;
            cluster.spec.providers = providers;
            cluster.spec.models = models;
            cluster.spec.lease_ttl_ms = lease_ttl_ms;

            snap = Self::recompute_cluster_status_in_tx(&tx, &mut cluster, &runtime)?;
            Self::save_cluster_in_tx(&tx, &mut cluster)?;

            if cluster.status.effective_system_prompt != prev_prompt {
                Self::sync_idle_session_cluster_prompts_in_tx(
                    &tx,
                    &cluster.status.effective_system_prompt,
                )?;
            }
            updated_nodes = Self::refresh_nodes_with_cluster_models_in_tx(&tx, &snap)?;
            dispatches = Self::schedule_pending_in_tx(&tx, &mut events_to_publish)?;
            tx.commit()?;
            cluster
        };

        *self
            .cluster_models
            .write()
            .expect("cluster_models rwlock poisoned") = snap;
        self.publish_events(events_to_publish);
        self.publish_dispatches(dispatches);
        Ok((cluster, updated_nodes))
    }

    pub fn update_cluster_discovery_state(
        &self,
        discovered: &[DiscoveredClusterModelHint],
        has_global_api_key: bool,
        last_models_refreshed_at: Option<DateTime<Utc>>,
        last_models_error: Option<String>,
    ) -> Result<(Cluster, Vec<Node>), StoreError> {
        let runtime = {
            let mut guard = self
                .cluster_runtime
                .write()
                .expect("cluster_runtime rwlock poisoned");
            guard.discovered = discovered.to_vec();
            guard.has_global_api_key = has_global_api_key;
            guard.last_models_refreshed_at = last_models_refreshed_at;
            guard.last_models_error = last_models_error;
            guard.clone()
        };

        let mut events_to_publish = Vec::new();
        let dispatches;
        let updated_nodes;
        let snap;
        let cluster = {
            let mut conn = self.conn.lock().expect("store mutex poisoned");
            let tx = conn.transaction()?;
            let mut cluster = Self::load_cluster_in_tx(&tx)?;
            snap = Self::recompute_cluster_status_in_tx(&tx, &mut cluster, &runtime)?;
            Self::save_cluster_in_tx(&tx, &mut cluster)?;
            updated_nodes = Self::refresh_nodes_with_cluster_models_in_tx(&tx, &snap)?;
            dispatches = Self::schedule_pending_in_tx(&tx, &mut events_to_publish)?;
            tx.commit()?;
            cluster
        };

        *self
            .cluster_models
            .write()
            .expect("cluster_models rwlock poisoned") = snap;
        self.publish_events(events_to_publish);
        self.publish_dispatches(dispatches);
        Ok((cluster, updated_nodes))
    }

    pub fn set_cluster_spec_extensions(
        &self,
        repositories: Vec<ExtensionRepoEntry>,
        extensions: Vec<ClusterExtensionSpec>,
        interceptors: Vec<ClusterInterceptorSpec>,
    ) -> Result<(Cluster, bool), StoreError> {
        let runtime = self
            .cluster_runtime
            .read()
            .expect("cluster_runtime rwlock poisoned")
            .clone();
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let mut cluster = Self::load_cluster_in_tx(&tx)?;

        let prev_repos = cluster.status.effective_repositories.clone();
        let prev_exts = cluster.status.effective_extensions.clone();
        let prev_ics = cluster.status.effective_interceptors.clone();

        cluster.spec.repositories = repositories;
        cluster.spec.extensions = extensions;
        cluster.spec.interceptors = interceptors;

        let _ = Self::recompute_cluster_status_in_tx(&tx, &mut cluster, &runtime)?;
        let ext_changed = cluster.status.effective_repositories != prev_repos
            || cluster.status.effective_extensions != prev_exts
            || cluster.status.effective_interceptors != prev_ics;
        if ext_changed {
            let rev = Self::bump_extension_revision_in_tx(&tx)?;
            cluster.status.extension_revision = rev;
        }
        Self::save_cluster_in_tx(&tx, &mut cluster)?;
        tx.commit()?;
        Ok((cluster, ext_changed))
    }

    pub fn patch_cluster(
        &self,
        patch: PatchClusterRequest,
    ) -> Result<(Cluster, ClusterPatchEffects), StoreError> {
        let runtime = self
            .cluster_runtime
            .read()
            .expect("cluster_runtime rwlock poisoned")
            .clone();
        let mut events_to_publish = Vec::new();
        let dispatches;
        let snap;
        let updated_nodes;
        let ext_changed;
        let auto_discover_changed;

        let cluster = {
            let mut conn = self.conn.lock().expect("store mutex poisoned");
            let tx = conn.transaction()?;
            let mut cluster = Self::load_cluster_in_tx(&tx)?;
            let prev_prompt = cluster.status.effective_system_prompt.clone();
            let prev_auto_discover = cluster.status.effective_auto_discover_models;
            let prev_default_model = cluster.status.effective_default_model.clone();
            let prev_model_ids = cluster.status.active_model_ids();
            let prev_repos = cluster.status.effective_repositories.clone();
            let prev_exts = cluster.status.effective_extensions.clone();
            let prev_ics = cluster.status.effective_interceptors.clone();

            let mut changed = false;
            if let Some(meta_patch) = patch.metadata {
                changed |= cluster.metadata.apply_patch(meta_patch);
            }

            if let Some(ms_patch) = patch.mut_spec {
                if let Some(prompt_opt) = ms_patch.system_prompt {
                    if cluster.mut_spec.system_prompt != prompt_opt {
                        cluster.mut_spec.system_prompt = prompt_opt;
                        changed = true;
                    }
                }
                if let Some(auto_opt) = ms_patch.auto_discover_models {
                    if cluster.mut_spec.auto_discover_models != auto_opt {
                        cluster.mut_spec.auto_discover_models = auto_opt;
                        changed = true;
                    }
                }
                if let Some(def_opt) = ms_patch.default_model {
                    let normalized = match def_opt {
                        Some(s) => {
                            let trimmed = s.trim();
                            if trimmed.is_empty() {
                                return Err(StoreError::Validation(
                                    ProtocolValidationError::EmptyModelName,
                                ));
                            }
                            Some(trimmed.to_string())
                        }
                        None => None,
                    };
                    if cluster.mut_spec.default_model != normalized {
                        cluster.mut_spec.default_model = normalized;
                        changed = true;
                    }
                }
                if let Some(models_opt) = ms_patch.models {
                    if let Some(ref map) = models_opt {
                        validate_cluster_models(map, &cluster.spec, &runtime.discovered)?;
                    }
                    if cluster.mut_spec.models != models_opt {
                        cluster.mut_spec.models = models_opt;
                        changed = true;
                    }
                }
                if let Some(repos_opt) = ms_patch.repositories {
                    if let Some(ref repos) = repos_opt {
                        validate_cluster_repositories(repos)?;
                    }
                    if cluster.mut_spec.repositories != repos_opt {
                        cluster.mut_spec.repositories = repos_opt;
                        changed = true;
                    }
                }
                if let Some(exts_opt) = ms_patch.extensions {
                    if let Some(ref exts) = exts_opt {
                        validate_cluster_extensions(exts)?;
                    }
                    if cluster.mut_spec.extensions != exts_opt {
                        cluster.mut_spec.extensions = exts_opt;
                        changed = true;
                    }
                }
                if let Some(ics_opt) = ms_patch.interceptors {
                    if let Some(ref ics) = ics_opt {
                        validate_cluster_interceptors(ics)?;
                    }
                    if cluster.mut_spec.interceptors != ics_opt {
                        cluster.mut_spec.interceptors = ics_opt;
                        changed = true;
                    }
                }
            }

            if changed {
                cluster.metadata.generation = cluster.metadata.generation.next();
            }

            snap = Self::recompute_cluster_status_in_tx(&tx, &mut cluster, &runtime)?;

            ext_changed = cluster.status.effective_repositories != prev_repos
                || cluster.status.effective_extensions != prev_exts
                || cluster.status.effective_interceptors != prev_ics;
            if ext_changed {
                let rev = Self::bump_extension_revision_in_tx(&tx)?;
                cluster.status.extension_revision = rev;
            }

            auto_discover_changed =
                cluster.status.effective_auto_discover_models != prev_auto_discover;

            Self::save_cluster_in_tx(&tx, &mut cluster)?;

            if cluster.status.effective_system_prompt != prev_prompt {
                Self::sync_idle_session_cluster_prompts_in_tx(
                    &tx,
                    &cluster.status.effective_system_prompt,
                )?;
            }

            let models_changed = cluster.status.effective_default_model != prev_default_model
                || cluster.status.active_model_ids() != prev_model_ids;
            updated_nodes = if models_changed {
                Self::refresh_nodes_with_cluster_models_in_tx(&tx, &snap)?
            } else {
                Vec::new()
            };
            dispatches = Self::schedule_pending_in_tx(&tx, &mut events_to_publish)?;
            tx.commit()?;
            cluster
        };

        *self
            .cluster_models
            .write()
            .expect("cluster_models rwlock poisoned") = snap;
        self.publish_events(events_to_publish);
        self.publish_dispatches(dispatches);
        Ok((
            cluster,
            ClusterPatchEffects {
                updated_nodes,
                ext_changed,
                auto_discover_changed,
            },
        ))
    }
}
