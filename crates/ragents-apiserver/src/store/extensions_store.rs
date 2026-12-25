use super::{SqliteStore, StoreError};
use ragents_protocol::*;
use rusqlite::{params, OptionalExtension, Transaction};
use std::collections::BTreeSet;

impl SqliteStore {
    pub(crate) fn load_extension_revision_in_tx(tx: &Transaction<'_>) -> Result<u64, StoreError> {
        let val: String = tx
            .query_row(
                "SELECT value FROM store_meta WHERE key = 'extension_revision'",
                [],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or_else(|| "0".to_string());
        Ok(val.parse::<u64>().unwrap_or(0))
    }

    pub(crate) fn bump_extension_revision_in_tx(tx: &Transaction<'_>) -> Result<u64, StoreError> {
        let next = Self::load_extension_revision_in_tx(tx)? + 1;
        tx.execute(
            "INSERT INTO store_meta (key, value) VALUES ('extension_revision', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![next.to_string()],
        )?;
        Ok(next)
    }

    pub(crate) fn load_cluster_extensions_in_tx(
        tx: &Transaction<'_>,
    ) -> Result<Vec<ClusterExtensionSpec>, StoreError> {
        Ok(Self::load_cluster_in_tx(tx)?.status.effective_extensions)
    }

    pub(crate) fn collect_artifacts_for_node_in_tx(
        tx: &Transaction<'_>,
        node_mut_spec: &NodeMutSpec,
    ) -> Result<(Vec<ResolvedInterceptorSpec>, Vec<ResolvedExtensionArtifact>), StoreError> {
        let cluster = Self::load_cluster_in_tx(tx)?;
        let cluster_exts = cluster.status.effective_extensions;
        let cluster_interceptors = cluster.status.effective_interceptors;
        let effective_interceptors = merge_interceptors_for_node(
            &cluster_interceptors,
            &node_mut_spec.extra_interceptors,
            &node_mut_spec.interceptor_overrides,
        );

        let mut effective_exts_by_id: std::collections::BTreeMap<String, ClusterExtensionSpec> =
            std::collections::BTreeMap::new();
        for ext in cluster_exts {
            effective_exts_by_id.insert(ext.id.canonical_full(), ext);
        }
        for ext in &node_mut_spec.extra_extensions {
            effective_exts_by_id.insert(ext.id.canonical_full(), ext.clone());
        }

        let mut seen = BTreeSet::new();
        let mut artifacts = Vec::new();

        for ext in effective_exts_by_id.into_values() {
            let key = (ext.id.canonical_full(), ext.sha256.clone());
            if seen.insert(key) {
                artifacts.push(ResolvedExtensionArtifact {
                    id: ext.id,
                    kind: ext.kind,
                    version: ext.version,
                    wasm_url: ext.wasm_url,
                    mirrors: ext.mirrors,
                    sha256: ext.sha256,
                });
            }
        }

        for ic in &effective_interceptors {
            if let ClusterInterceptorDriver::Wasm {
                extension_id,
                version,
                wasm_url,
                mirrors,
                sha256,
                ..
            } = &ic.driver
            {
                let key = (extension_id.canonical_full(), sha256.clone());
                if seen.insert(key) {
                    artifacts.push(ResolvedExtensionArtifact {
                        id: extension_id.clone(),
                        kind: ExtensionKind::DaemonInterceptor,
                        version: *version,
                        wasm_url: wasm_url.clone(),
                        mirrors: mirrors.clone(),
                        sha256: sha256.clone(),
                    });
                }
            }
        }

        Ok((effective_interceptors, artifacts))
    }

    pub fn get_cluster_extensions_snapshot(&self) -> Result<ClusterExtensionsSnapshot, StoreError> {
        let cluster = self.get_cluster()?;
        Ok(ClusterExtensionsSnapshot {
            revision: cluster.status.extension_revision,
            repositories: cluster.status.effective_repositories,
            extensions: cluster.status.effective_extensions,
            interceptors: cluster.status.effective_interceptors,
        })
    }

    pub fn list_public_cluster_extensions(
        &self,
    ) -> Result<Vec<ClusterExtensionPublicInfo>, StoreError> {
        let cluster = self.get_cluster()?;
        Ok(cluster
            .status
            .effective_extensions
            .into_iter()
            .map(|e| ClusterExtensionPublicInfo {
                id: e.id,
                kind: e.kind,
                version: e.version,
                version_track: e.version_track,
                enabled: e.enabled,
                config: e.config,
            })
            .collect())
    }

    pub fn list_extension_repos(&self) -> Result<Vec<ExtensionRepoEntry>, StoreError> {
        Ok(self.get_cluster()?.status.effective_repositories)
    }

    pub fn upsert_extension_repo(
        &self,
        repo: ExtensionRepoEntry,
    ) -> Result<Vec<ExtensionRepoEntry>, StoreError> {
        repo.validate()?;
        let runtime = self
            .cluster_runtime
            .read()
            .expect("cluster_runtime rwlock poisoned")
            .clone();
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let mut cluster = Self::load_cluster_in_tx(&tx)?;
        let mut repos = cluster
            .mut_spec
            .repositories
            .take()
            .unwrap_or_else(|| cluster.spec.repositories.clone());
        if let Some(existing) = repos.iter_mut().find(|r| r.name == repo.name) {
            *existing = repo;
        } else {
            repos.push(repo);
        }
        cluster.mut_spec.repositories = Some(repos);
        cluster.metadata.generation = cluster.metadata.generation.next();
        let _ = Self::recompute_cluster_status_in_tx(&tx, &mut cluster, &runtime)?;
        Self::save_cluster_in_tx(&tx, &mut cluster)?;
        tx.commit()?;
        Ok(cluster.status.effective_repositories)
    }

    pub fn rename_extension_repo(
        &self,
        old_name: &str,
        new_name: &str,
    ) -> Result<Vec<ExtensionRepoEntry>, StoreError> {
        let check = ExtensionRepoEntry {
            name: new_name.to_string(),
            index_url: "https://example.com/index.json".to_string(),
            enabled: true,
            allow: vec![],
            deny: vec![],
        };
        check.validate()?;
        if old_name == new_name {
            return self.list_extension_repos();
        }
        let runtime = self
            .cluster_runtime
            .read()
            .expect("cluster_runtime rwlock poisoned")
            .clone();
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let mut cluster = Self::load_cluster_in_tx(&tx)?;
        let mut repos = cluster
            .mut_spec
            .repositories
            .take()
            .unwrap_or_else(|| cluster.spec.repositories.clone());

        if repos.iter().any(|r| r.name == new_name) {
            return Err(StoreError::Conflict(format!(
                "extension repository '{new_name}' already exists"
            )));
        }
        let Some(target) = repos.iter_mut().find(|r| r.name == old_name) else {
            return Err(StoreError::NotFound(format!(
                "extension repository '{old_name}'"
            )));
        };
        target.name = new_name.to_string();
        cluster.mut_spec.repositories = Some(repos);
        cluster.metadata.generation = cluster.metadata.generation.next();
        let _ = Self::recompute_cluster_status_in_tx(&tx, &mut cluster, &runtime)?;
        Self::save_cluster_in_tx(&tx, &mut cluster)?;
        tx.commit()?;
        Ok(cluster.status.effective_repositories)
    }

    pub fn delete_extension_repo(&self, name: &str) -> Result<bool, StoreError> {
        let runtime = self
            .cluster_runtime
            .read()
            .expect("cluster_runtime rwlock poisoned")
            .clone();
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let mut cluster = Self::load_cluster_in_tx(&tx)?;
        let mut repos = cluster
            .mut_spec
            .repositories
            .take()
            .unwrap_or_else(|| cluster.spec.repositories.clone());
        let before = repos.len();
        repos.retain(|r| r.name != name);
        let removed = repos.len() < before;
        if removed {
            cluster.mut_spec.repositories = Some(repos);
            cluster.metadata.generation = cluster.metadata.generation.next();
            let _ = Self::recompute_cluster_status_in_tx(&tx, &mut cluster, &runtime)?;
            Self::save_cluster_in_tx(&tx, &mut cluster)?;
        }
        tx.commit()?;
        Ok(removed)
    }

    pub fn import_repo_collection(
        &self,
        collection: RepoCollectionSpec,
        replace: bool,
    ) -> Result<Vec<ExtensionRepoEntry>, StoreError> {
        collection.validate()?;
        let runtime = self
            .cluster_runtime
            .read()
            .expect("cluster_runtime rwlock poisoned")
            .clone();
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let mut cluster = Self::load_cluster_in_tx(&tx)?;
        let mut repos = if replace {
            Vec::new()
        } else {
            cluster
                .mut_spec
                .repositories
                .take()
                .unwrap_or_else(|| cluster.spec.repositories.clone())
        };
        for repo in collection.repositories {
            if let Some(existing) = repos.iter_mut().find(|r| r.name == repo.name) {
                *existing = repo;
            } else {
                repos.push(repo);
            }
        }
        cluster.mut_spec.repositories = Some(repos);
        cluster.metadata.generation = cluster.metadata.generation.next();
        let _ = Self::recompute_cluster_status_in_tx(&tx, &mut cluster, &runtime)?;
        Self::save_cluster_in_tx(&tx, &mut cluster)?;
        tx.commit()?;
        Ok(cluster.status.effective_repositories)
    }

    pub fn upsert_cluster_extension(
        &self,
        spec: ClusterExtensionSpec,
    ) -> Result<(ClusterExtensionSpec, u64), StoreError> {
        if spec.id.is_local_dev() {
            return Err(StoreError::Validation(
                ProtocolValidationError::InvalidExtensionId(
                    "cannot install 'local:' hot-debug extension into cluster catalog".to_string(),
                ),
            ));
        }
        let runtime = self
            .cluster_runtime
            .read()
            .expect("cluster_runtime rwlock poisoned")
            .clone();
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let mut cluster = Self::load_cluster_in_tx(&tx)?;
        let mut exts = cluster
            .mut_spec
            .extensions
            .take()
            .unwrap_or_else(|| cluster.spec.extensions.clone());
        let canonical = spec.id.canonical_full();
        if let Some(existing) = exts.iter_mut().find(|e| e.id.canonical_full() == canonical) {
            *existing = spec.clone();
        } else {
            exts.push(spec.clone());
            exts.sort_by_key(|a| a.id.canonical_full());
        }
        cluster.mut_spec.extensions = Some(exts);
        cluster.metadata.generation = cluster.metadata.generation.next();
        let rev = Self::bump_extension_revision_in_tx(&tx)?;
        let _ = Self::recompute_cluster_status_in_tx(&tx, &mut cluster, &runtime)?;
        cluster.status.extension_revision = rev;
        Self::save_cluster_in_tx(&tx, &mut cluster)?;
        tx.commit()?;
        Ok((spec, rev))
    }

    pub fn patch_cluster_extension(
        &self,
        id: &CanonicalExtensionId,
        patch: PatchClusterExtensionRequest,
    ) -> Result<(ClusterExtensionSpec, u64), StoreError> {
        let runtime = self
            .cluster_runtime
            .read()
            .expect("cluster_runtime rwlock poisoned")
            .clone();
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let mut cluster = Self::load_cluster_in_tx(&tx)?;
        let mut exts = cluster
            .mut_spec
            .extensions
            .take()
            .unwrap_or_else(|| cluster.spec.extensions.clone());
        let canonical = id.canonical_full();
        let Some(target) = exts.iter_mut().find(|e| e.id.canonical_full() == canonical) else {
            return Err(StoreError::NotFound(format!("cluster extension '{id}'")));
        };
        if let Some(en) = patch.enabled {
            target.enabled = en;
        }
        if let Some(cfg) = patch.config {
            target.config = cfg;
        }
        if let Some(cfg_patch) = patch.config_patch {
            json_merge_patch(&mut target.config, &cfg_patch);
        }
        if let Some(dirs) = patch.allowed_dirs {
            target.allowed_dirs = dirs;
        }
        if let Some(env_pats) = patch.filter_env {
            target.filter_env = env_pats;
        }
        let updated_spec = target.clone();
        cluster.mut_spec.extensions = Some(exts);
        cluster.metadata.generation = cluster.metadata.generation.next();
        let rev = Self::bump_extension_revision_in_tx(&tx)?;
        let _ = Self::recompute_cluster_status_in_tx(&tx, &mut cluster, &runtime)?;
        cluster.status.extension_revision = rev;
        Self::save_cluster_in_tx(&tx, &mut cluster)?;
        tx.commit()?;
        Ok((updated_spec, rev))
    }

    pub fn delete_cluster_extension(
        &self,
        id: &CanonicalExtensionId,
    ) -> Result<(bool, u64), StoreError> {
        let runtime = self
            .cluster_runtime
            .read()
            .expect("cluster_runtime rwlock poisoned")
            .clone();
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let mut cluster = Self::load_cluster_in_tx(&tx)?;
        let mut exts = cluster
            .mut_spec
            .extensions
            .take()
            .unwrap_or_else(|| cluster.spec.extensions.clone());
        let canonical = id.canonical_full();
        let before = exts.len();
        exts.retain(|e| e.id.canonical_full() != canonical);
        let removed = exts.len() < before;
        let rev = if removed {
            let rev = Self::bump_extension_revision_in_tx(&tx)?;
            cluster.mut_spec.extensions = Some(exts);
            cluster.metadata.generation = cluster.metadata.generation.next();
            let _ = Self::recompute_cluster_status_in_tx(&tx, &mut cluster, &runtime)?;
            cluster.status.extension_revision = rev;
            Self::save_cluster_in_tx(&tx, &mut cluster)?;
            rev
        } else {
            Self::load_extension_revision_in_tx(&tx)?
        };
        tx.commit()?;
        Ok((removed, rev))
    }

    pub fn upsert_cluster_interceptor(
        &self,
        spec: ClusterInterceptorSpec,
    ) -> Result<(ClusterInterceptorSpec, u64), StoreError> {
        if spec.id.trim().is_empty() {
            return Err(StoreError::Validation(
                ProtocolValidationError::InvalidExtensionId(
                    "interceptor id cannot be empty".to_string(),
                ),
            ));
        }
        let runtime = self
            .cluster_runtime
            .read()
            .expect("cluster_runtime rwlock poisoned")
            .clone();
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let mut cluster = Self::load_cluster_in_tx(&tx)?;
        let mut ics = cluster
            .mut_spec
            .interceptors
            .take()
            .unwrap_or_else(|| cluster.spec.interceptors.clone());
        if let Some(existing) = ics.iter_mut().find(|ic| ic.id == spec.id) {
            *existing = spec.clone();
        } else {
            ics.push(spec.clone());
            ics.sort_by(|a, b| a.id.cmp(&b.id));
        }
        cluster.mut_spec.interceptors = Some(ics);
        cluster.metadata.generation = cluster.metadata.generation.next();
        let rev = Self::bump_extension_revision_in_tx(&tx)?;
        let _ = Self::recompute_cluster_status_in_tx(&tx, &mut cluster, &runtime)?;
        cluster.status.extension_revision = rev;
        Self::save_cluster_in_tx(&tx, &mut cluster)?;
        tx.commit()?;
        Ok((spec, rev))
    }

    pub fn delete_cluster_interceptor(&self, id: &str) -> Result<(bool, u64), StoreError> {
        let runtime = self
            .cluster_runtime
            .read()
            .expect("cluster_runtime rwlock poisoned")
            .clone();
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let mut cluster = Self::load_cluster_in_tx(&tx)?;
        let mut ics = cluster
            .mut_spec
            .interceptors
            .take()
            .unwrap_or_else(|| cluster.spec.interceptors.clone());
        let before = ics.len();
        ics.retain(|ic| ic.id != id);
        let removed = ics.len() < before;
        let rev = if removed {
            let rev = Self::bump_extension_revision_in_tx(&tx)?;
            cluster.mut_spec.interceptors = Some(ics);
            cluster.metadata.generation = cluster.metadata.generation.next();
            let _ = Self::recompute_cluster_status_in_tx(&tx, &mut cluster, &runtime)?;
            cluster.status.extension_revision = rev;
            Self::save_cluster_in_tx(&tx, &mut cluster)?;
            rev
        } else {
            Self::load_extension_revision_in_tx(&tx)?
        };
        tx.commit()?;
        Ok((removed, rev))
    }

    pub fn resolve_node_startup_extensions(
        &self,
        node_mut_spec: &NodeMutSpec,
    ) -> Result<
        (
            u64,
            Vec<ResolvedInterceptorSpec>,
            Vec<ResolvedExtensionArtifact>,
        ),
        StoreError,
    > {
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let rev = Self::load_extension_revision_in_tx(&tx)?;
        let (interceptors, artifacts) = Self::collect_artifacts_for_node_in_tx(&tx, node_mut_spec)?;
        tx.commit()?;
        Ok((rev, interceptors, artifacts))
    }

    #[allow(clippy::type_complexity)]
    pub fn collect_all_node_sync_artifacts(
        &self,
    ) -> Result<
        (
            u64,
            Vec<(
                NodeId,
                Vec<ResolvedInterceptorSpec>,
                Vec<ResolvedExtensionArtifact>,
            )>,
        ),
        StoreError,
    > {
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let rev = Self::load_extension_revision_in_tx(&tx)?;
        let mut stmt = tx.prepare("SELECT node_id, mut_spec_json FROM nodes")?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
        let mut list = Vec::new();
        for row in rows {
            let (nid_str, mut_spec_json) = row?;
            let node_mut_spec: NodeMutSpec = serde_json::from_str(&mut_spec_json)?;
            let (effective_interceptors, artifacts) =
                Self::collect_artifacts_for_node_in_tx(&tx, &node_mut_spec)?;
            list.push((NodeId::new(nid_str), effective_interceptors, artifacts));
        }
        drop(stmt);
        tx.commit()?;
        Ok((rev, list))
    }

    pub fn get_config_seed_hash(&self) -> Result<Option<String>, StoreError> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let val = conn
            .query_row(
                "SELECT value FROM store_meta WHERE key = 'extension_config_seed_hash'",
                [],
                |r| r.get::<_, String>(0),
            )
            .optional()?;
        Ok(val)
    }

    pub fn set_config_seed_hash(&self, hash: &str) -> Result<(), StoreError> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        conn.execute(
            "INSERT INTO store_meta (key, value) VALUES ('extension_config_seed_hash', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![hash],
        )?;
        Ok(())
    }
}
