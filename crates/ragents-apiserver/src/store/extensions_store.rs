use super::{SqliteStore, StoreError};
use chrono::Utc;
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

    pub(crate) fn load_extension_repos_in_tx(
        tx: &Transaction<'_>,
    ) -> Result<Vec<ExtensionRepoEntry>, StoreError> {
        let mut stmt = tx.prepare(
            "SELECT name, index_url, enabled, allow_json, deny_json FROM cluster_extension_repos
             ORDER BY sort_order ASC, name ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            let enabled_i: i64 = r.get(2)?;
            let allow_raw: String = r.get(3)?;
            let deny_raw: String = r.get(4)?;
            Ok((r.get(0)?, r.get(1)?, enabled_i != 0, allow_raw, deny_raw))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (name, index_url, enabled, allow_raw, deny_raw) = row?;
            let allow: Vec<String> = serde_json::from_str(&allow_raw)?;
            let deny: Vec<String> = serde_json::from_str(&deny_raw)?;
            out.push(ExtensionRepoEntry {
                name,
                index_url,
                enabled,
                allow,
                deny,
            });
        }
        Ok(out)
    }

    pub(crate) fn load_cluster_extensions_in_tx(
        tx: &Transaction<'_>,
    ) -> Result<Vec<ClusterExtensionSpec>, StoreError> {
        let mut stmt =
            tx.prepare("SELECT spec_json FROM cluster_extensions ORDER BY canonical_id ASC")?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for row in rows {
            let spec: ClusterExtensionSpec = serde_json::from_str(&row?)?;
            out.push(spec);
        }
        Ok(out)
    }

    pub(crate) fn load_cluster_interceptors_in_tx(
        tx: &Transaction<'_>,
    ) -> Result<Vec<ClusterInterceptorSpec>, StoreError> {
        let mut stmt = tx.prepare("SELECT spec_json FROM cluster_interceptors ORDER BY id ASC")?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for row in rows {
            let spec: ClusterInterceptorSpec = serde_json::from_str(&row?)?;
            out.push(spec);
        }
        Ok(out)
    }

    pub(crate) fn collect_artifacts_for_node_in_tx(
        tx: &Transaction<'_>,
        node_mut_spec: &NodeMutSpec,
    ) -> Result<(Vec<ResolvedInterceptorSpec>, Vec<ResolvedExtensionArtifact>), StoreError> {
        let cluster_exts = Self::load_cluster_extensions_in_tx(tx)?;
        let cluster_interceptors = Self::load_cluster_interceptors_in_tx(tx)?;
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
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let revision = Self::load_extension_revision_in_tx(&tx)?;
        let repositories = Self::load_extension_repos_in_tx(&tx)?;
        let extensions = Self::load_cluster_extensions_in_tx(&tx)?;
        let interceptors = Self::load_cluster_interceptors_in_tx(&tx)?;
        tx.commit()?;
        Ok(ClusterExtensionsSnapshot {
            revision,
            repositories,
            extensions,
            interceptors,
        })
    }

    pub fn list_public_cluster_extensions(
        &self,
    ) -> Result<Vec<ClusterExtensionPublicInfo>, StoreError> {
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let extensions = Self::load_cluster_extensions_in_tx(&tx)?;
        tx.commit()?;
        Ok(extensions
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
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let repos = Self::load_extension_repos_in_tx(&tx)?;
        tx.commit()?;
        Ok(repos)
    }

    pub fn upsert_extension_repo(
        &self,
        repo: ExtensionRepoEntry,
    ) -> Result<Vec<ExtensionRepoEntry>, StoreError> {
        repo.validate()?;
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let now = Utc::now().to_rfc3339();
        let next_order: i64 = tx
            .query_row(
                "SELECT COALESCE(MAX(sort_order), -1) + 1 FROM cluster_extension_repos",
                [],
                |r| r.get(0),
            )
            .unwrap_or(0);
        let allow_json = serde_json::to_string(&repo.allow)?;
        let deny_json = serde_json::to_string(&repo.deny)?;
        tx.execute(
            "INSERT INTO cluster_extension_repos (name, index_url, enabled, allow_json, deny_json, sort_order, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(name) DO UPDATE SET
                index_url = excluded.index_url,
                enabled = excluded.enabled,
                allow_json = excluded.allow_json,
                deny_json = excluded.deny_json,
                updated_at = excluded.updated_at",
            params![
                repo.name,
                repo.index_url,
                if repo.enabled { 1i64 } else { 0i64 },
                allow_json,
                deny_json,
                next_order,
                now
            ],
        )?;
        let repos = Self::load_extension_repos_in_tx(&tx)?;
        tx.commit()?;
        Ok(repos)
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
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let existing: Option<String> = tx
            .query_row(
                "SELECT index_url FROM cluster_extension_repos WHERE name = ?1",
                params![old_name],
                |r| r.get(0),
            )
            .optional()?;
        if existing.is_none() {
            return Err(StoreError::NotFound(format!(
                "extension repository '{old_name}'"
            )));
        }
        let conflict: Option<String> = tx
            .query_row(
                "SELECT name FROM cluster_extension_repos WHERE name = ?1",
                params![new_name],
                |r| r.get(0),
            )
            .optional()?;
        if conflict.is_some() {
            return Err(StoreError::Conflict(format!(
                "extension repository '{new_name}' already exists"
            )));
        }
        let now = Utc::now().to_rfc3339();
        tx.execute(
            "UPDATE cluster_extension_repos SET name = ?1, updated_at = ?2 WHERE name = ?3",
            params![new_name, now, old_name],
        )?;
        let repos = Self::load_extension_repos_in_tx(&tx)?;
        tx.commit()?;
        Ok(repos)
    }

    pub fn delete_extension_repo(&self, name: &str) -> Result<bool, StoreError> {
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let changed = tx.execute(
            "DELETE FROM cluster_extension_repos WHERE name = ?1",
            params![name],
        )?;
        tx.commit()?;
        Ok(changed > 0)
    }

    pub fn import_repo_collection(
        &self,
        collection: RepoCollectionSpec,
        replace: bool,
    ) -> Result<Vec<ExtensionRepoEntry>, StoreError> {
        collection.validate()?;
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let now = Utc::now().to_rfc3339();
        if replace {
            tx.execute("DELETE FROM cluster_extension_repos", [])?;
        }
        for (idx, repo) in collection.repositories.into_iter().enumerate() {
            let allow_json = serde_json::to_string(&repo.allow)?;
            let deny_json = serde_json::to_string(&repo.deny)?;
            tx.execute(
                "INSERT INTO cluster_extension_repos (name, index_url, enabled, allow_json, deny_json, sort_order, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(name) DO UPDATE SET
                    index_url = excluded.index_url,
                    enabled = excluded.enabled,
                    allow_json = excluded.allow_json,
                    deny_json = excluded.deny_json,
                    sort_order = excluded.sort_order,
                    updated_at = excluded.updated_at",
                params![
                    repo.name,
                    repo.index_url,
                    if repo.enabled { 1i64 } else { 0i64 },
                    allow_json,
                    deny_json,
                    idx as i64,
                    now
                ],
            )?;
        }
        let repos = Self::load_extension_repos_in_tx(&tx)?;
        tx.commit()?;
        Ok(repos)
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
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let now = Utc::now().to_rfc3339();
        let canonical = spec.id.canonical_full();
        let spec_json = serde_json::to_string(&spec)?;
        tx.execute(
            "INSERT INTO cluster_extensions (canonical_id, spec_json, updated_at)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(canonical_id) DO UPDATE SET
                spec_json = excluded.spec_json,
                updated_at = excluded.updated_at",
            params![canonical, spec_json, now],
        )?;
        let rev = Self::bump_extension_revision_in_tx(&tx)?;
        tx.commit()?;
        Ok((spec, rev))
    }

    pub fn patch_cluster_extension(
        &self,
        id: &CanonicalExtensionId,
        patch: PatchClusterExtensionRequest,
    ) -> Result<(ClusterExtensionSpec, u64), StoreError> {
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let canonical = id.canonical_full();
        let raw: Option<String> = tx
            .query_row(
                "SELECT spec_json FROM cluster_extensions WHERE canonical_id = ?1",
                params![canonical],
                |r| r.get(0),
            )
            .optional()?;
        let Some(raw_json) = raw else {
            return Err(StoreError::NotFound(format!("cluster extension '{id}'")));
        };
        let mut spec: ClusterExtensionSpec = serde_json::from_str(&raw_json)?;
        if let Some(en) = patch.enabled {
            spec.enabled = en;
        }
        if let Some(cfg) = patch.config {
            spec.config = cfg;
        }
        if let Some(cfg_patch) = patch.config_patch {
            json_merge_patch(&mut spec.config, &cfg_patch);
        }
        if let Some(dirs) = patch.allowed_dirs {
            spec.allowed_dirs = dirs;
        }
        if let Some(env_pats) = patch.filter_env {
            spec.filter_env = env_pats;
        }
        let now = Utc::now().to_rfc3339();
        tx.execute(
            "UPDATE cluster_extensions SET spec_json = ?1, updated_at = ?2 WHERE canonical_id = ?3",
            params![serde_json::to_string(&spec)?, now, canonical],
        )?;
        let rev = Self::bump_extension_revision_in_tx(&tx)?;
        tx.commit()?;
        Ok((spec, rev))
    }

    pub fn delete_cluster_extension(
        &self,
        id: &CanonicalExtensionId,
    ) -> Result<(bool, u64), StoreError> {
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let canonical = id.canonical_full();
        let changed = tx.execute(
            "DELETE FROM cluster_extensions WHERE canonical_id = ?1",
            params![canonical],
        )?;
        let rev = if changed > 0 {
            Self::bump_extension_revision_in_tx(&tx)?
        } else {
            Self::load_extension_revision_in_tx(&tx)?
        };
        tx.commit()?;
        Ok((changed > 0, rev))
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
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let now = Utc::now().to_rfc3339();
        tx.execute(
            "INSERT INTO cluster_interceptors (id, spec_json, updated_at)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(id) DO UPDATE SET
                spec_json = excluded.spec_json,
                updated_at = excluded.updated_at",
            params![spec.id, serde_json::to_string(&spec)?, now],
        )?;
        let rev = Self::bump_extension_revision_in_tx(&tx)?;
        tx.commit()?;
        Ok((spec, rev))
    }

    pub fn delete_cluster_interceptor(&self, id: &str) -> Result<(bool, u64), StoreError> {
        let mut conn = self.conn.lock().expect("store mutex poisoned");
        let tx = conn.transaction()?;
        let changed = tx.execute(
            "DELETE FROM cluster_interceptors WHERE id = ?1",
            params![id],
        )?;
        let rev = if changed > 0 {
            Self::bump_extension_revision_in_tx(&tx)?
        } else {
            Self::load_extension_revision_in_tx(&tx)?
        };
        tx.commit()?;
        Ok((changed > 0, rev))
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
