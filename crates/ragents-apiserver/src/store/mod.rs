mod activations;
mod extensions_store;
mod nodes;
mod realtime;
mod scheduler;
mod schema;
mod sessions;

use chrono::{DateTime, Utc};
use ragents_protocol::*;
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex, RwLock};
use thiserror::Error;
use tokio::sync::broadcast;

pub const MAX_ANCESTOR_TMP_SESSIONS: usize = 3;

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("serialization error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("validation error: {0}")]
    Validation(#[from] ProtocolValidationError),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("stale lease epoch for activation {activation_id}: expected {expected}, got {got}")]
    StaleLeaseEpoch {
        activation_id: String,
        expected: u64,
        got: u64,
    },
    #[error("node {node_id} does not support model '{model}' (supported: {supported:?})")]
    UnsupportedModelOnNode {
        node_id: String,
        model: String,
        supported: Vec<String>,
    },
    #[error("forbidden: {0}")]
    Forbidden(String),
}

#[derive(Debug, Clone)]
pub struct CreateActivationRequest {
    pub activation_id: Option<ActivationId>,
    pub labels: BTreeMap<String, String>,
    pub spec: ActivationSpec,
}

#[derive(Debug, Clone)]
pub struct ScheduledDispatch {
    pub node_id: NodeId,
    pub session: Session,
    pub activation: Activation,
    pub lease_epoch: LeaseEpoch,
    pub cluster_system_prompt: String,
    pub node_spec: NodeSpec,
    pub effective_extensions: Vec<EffectiveExtensionSpec>,
}

#[derive(Debug, Clone)]
pub struct ReconcileNotice {
    pub node_id: NodeId,
    pub session_id: SessionId,
    pub activation_id: ActivationId,
    pub lease_epoch: LeaseEpoch,
    pub desired_phase: DesiredActivationPhase,
    pub interaction_responses: BTreeMap<PermissionRequestId, PermissionResolutionSpec>,
}

#[derive(Debug, Clone)]
pub struct PatchActivationOutcome {
    pub activation: Activation,
    pub reconcile_notice: Option<ReconcileNotice>,
    pub newly_scheduled: Vec<ScheduledDispatch>,
}

#[derive(Debug, Clone, Default)]
pub struct ClusterModelSnapshot {
    pub default_model: Option<String>,
    pub model_ids: Vec<String>,
}

#[derive(Clone)]
pub struct SqliteStore {
    pub(crate) conn: Arc<Mutex<Connection>>,
    pub(crate) cluster_models: Arc<RwLock<ClusterModelSnapshot>>,
    pub(crate) event_tx: broadcast::Sender<SessionEventEnvelope>,
    pub(crate) dispatch_tx: broadcast::Sender<ScheduledDispatch>,
    pub(crate) reconcile_tx: broadcast::Sender<ReconcileNotice>,
}

impl SqliteStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        if let Some(parent) = path.as_ref().parent() {
            if !parent.as_os_str().is_empty() {
                let _ = std::fs::create_dir_all(parent);
            }
        }
        let conn = Connection::open(path)?;
        Self::from_connection(conn)
    }

    pub fn open_in_memory() -> Result<Self, StoreError> {
        let conn = Connection::open_in_memory()?;
        Self::from_connection(conn)
    }

    fn from_connection(conn: Connection) -> Result<Self, StoreError> {
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA foreign_keys = ON;
             PRAGMA synchronous = NORMAL;
             PRAGMA busy_timeout = 5000;",
        )?;

        Self::init_schema(&conn)?;

        if let Ok(env_prompt) = std::env::var("RAGENTS_SYSTEM_PROMPT") {
            let trimmed = env_prompt.trim();
            if !trimmed.is_empty() {
                let current: String = conn
                    .query_row(
                        "SELECT value FROM store_meta WHERE key = 'cluster_system_prompt'",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap_or_default();
                if current.trim().is_empty() {
                    let _ = conn.execute(
                        "UPDATE store_meta SET value = ?1 WHERE key = 'cluster_system_prompt'",
                        params![trimmed],
                    );
                }
            }
        }

        let (event_tx, _) = broadcast::channel(4096);
        let (dispatch_tx, _) = broadcast::channel(1024);
        let (reconcile_tx, _) = broadcast::channel(1024);

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            cluster_models: Arc::new(RwLock::new(ClusterModelSnapshot::default())),
            event_tx,
            dispatch_tx,
            reconcile_tx,
        })
    }

    pub fn get_cluster_models_snapshot(&self) -> ClusterModelSnapshot {
        self.cluster_models
            .read()
            .expect("cluster_models rwlock poisoned")
            .clone()
    }

    pub fn set_cluster_models(&self, default_model: Option<String>, model_ids: Vec<String>) {
        let snap = ClusterModelSnapshot {
            default_model,
            model_ids,
        };
        *self
            .cluster_models
            .write()
            .expect("cluster_models rwlock poisoned") = snap.clone();

        let _ = self.refresh_nodes_with_cluster_models(&snap);
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<SessionEventEnvelope> {
        self.event_tx.subscribe()
    }

    pub fn subscribe_dispatches(&self) -> broadcast::Receiver<ScheduledDispatch> {
        self.dispatch_tx.subscribe()
    }

    pub fn subscribe_reconciles(&self) -> broadcast::Receiver<ReconcileNotice> {
        self.reconcile_tx.subscribe()
    }

    pub(crate) fn next_resource_version(
        tx: &rusqlite::Transaction<'_>,
    ) -> Result<ResourceVersion, StoreError> {
        let current_str: String = tx.query_row(
            "SELECT value FROM store_meta WHERE key = 'global_resource_version'",
            [],
            |row| row.get(0),
        )?;
        let next = current_str.parse::<u64>().unwrap_or(0).saturating_add(1);
        tx.execute(
            "UPDATE store_meta SET value = ?1 WHERE key = 'global_resource_version'",
            params![next.to_string()],
        )?;
        Ok(ResourceVersion::new(next))
    }

    pub fn current_resource_version(&self) -> Result<ResourceVersion, StoreError> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let current_str: String = conn.query_row(
            "SELECT value FROM store_meta WHERE key = 'global_resource_version'",
            [],
            |row| row.get(0),
        )?;
        Ok(ResourceVersion::new(
            current_str.parse::<u64>().unwrap_or(0),
        ))
    }

    pub(crate) fn load_cluster_system_prompt_in_tx(
        tx: &rusqlite::Transaction<'_>,
    ) -> Result<String, StoreError> {
        let val: Option<String> = tx
            .query_row(
                "SELECT value FROM store_meta WHERE key = 'cluster_system_prompt'",
                [],
                |row| row.get(0),
            )
            .optional()?;
        Ok(val.unwrap_or_default())
    }

    pub fn get_cluster_system_prompt(&self) -> Result<String, StoreError> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let val: Option<String> = conn
            .query_row(
                "SELECT value FROM store_meta WHERE key = 'cluster_system_prompt'",
                [],
                |row| row.get(0),
            )
            .optional()?;
        Ok(val.unwrap_or_default())
    }

    pub fn set_cluster_system_prompt(&self, prompt: &str) -> Result<(), StoreError> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        conn.execute(
            "INSERT INTO store_meta (key, value) VALUES ('cluster_system_prompt', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![prompt],
        )?;
        Ok(())
    }

    pub(crate) fn append_event_in_tx(
        tx: &rusqlite::Transaction<'_>,
        session_id: &SessionId,
        activation_id: Option<ActivationId>,
        turn_id: Option<TurnId>,
        batch_seq: Option<BatchSeq>,
        event: SessionEvent,
    ) -> Result<SessionEventEnvelope, StoreError> {
        let rv = Self::next_resource_version(tx)?;
        let next_event_seq: u64 = tx.query_row(
            "SELECT COALESCE(MAX(event_seq) + 1, 0) FROM events WHERE session_id = ?1",
            params![session_id.as_str()],
            |row| row.get(0),
        )?;
        let envelope = SessionEventEnvelope {
            resource_version: rv,
            event_seq: EventSeq::new(next_event_seq),
            event_id: EventId::generate(),
            session_id: session_id.clone(),
            activation_id: activation_id.clone(),
            turn_id: turn_id.clone(),
            created_at: Utc::now(),
            event,
        };
        let payload_json = serde_json::to_string(&envelope)?;
        tx.execute(
            "INSERT INTO events (
                resource_version, session_id, event_seq, event_id, kind,
                activation_id, turn_id, batch_seq, created_at, payload_json
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                rv.value() as i64,
                session_id.as_str(),
                next_event_seq as i64,
                envelope.event_id.as_str(),
                envelope.event.kind_name(),
                activation_id.as_ref().map(|a| a.as_str()),
                turn_id.as_ref().map(|t| t.as_str()),
                batch_seq.map(|b| b.value() as i64),
                envelope.created_at.to_rfc3339(),
                payload_json,
            ],
        )?;
        Ok(envelope)
    }

    pub(crate) fn publish_events(&self, events: Vec<SessionEventEnvelope>) {
        for ev in events {
            let _ = self.event_tx.send(ev);
        }
    }

    pub(crate) fn publish_dispatches(&self, dispatches: Vec<ScheduledDispatch>) {
        for d in dispatches {
            let _ = self.dispatch_tx.send(d);
        }
    }

    pub fn read_events_after(
        &self,
        session_id: Option<&SessionId>,
        after_rv: u64,
    ) -> Result<Vec<SessionEventEnvelope>, StoreError> {
        self.read_events_after_with_mode(session_id, after_rv, ContentFetchMode::Full)
    }

    pub fn read_events_after_with_mode(
        &self,
        session_id: Option<&SessionId>,
        after_rv: u64,
        mode: ContentFetchMode,
    ) -> Result<Vec<SessionEventEnvelope>, StoreError> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let mut events = Vec::new();
        if let Some(sess_id) = session_id {
            let mut stmt = conn.prepare(
                "SELECT payload_json FROM events
                 WHERE session_id = ?1 AND resource_version > ?2
                 ORDER BY resource_version ASC",
            )?;
            let rows = stmt.query_map(params![sess_id.as_str(), after_rv as i64], |r| {
                r.get::<_, String>(0)
            })?;
            for r in rows {
                let mut env: SessionEventEnvelope = serde_json::from_str(&r?)?;
                if mode == ContentFetchMode::View {
                    env.apply_view_mode();
                }
                events.push(env);
            }
        } else {
            let mut stmt = conn.prepare(
                "SELECT payload_json FROM events
                 WHERE resource_version > ?1
                 ORDER BY resource_version ASC",
            )?;
            let rows = stmt.query_map(params![after_rv as i64], |r| r.get::<_, String>(0))?;
            for r in rows {
                let mut env: SessionEventEnvelope = serde_json::from_str(&r?)?;
                if mode == ContentFetchMode::View {
                    env.apply_view_mode();
                }
                events.push(env);
            }
        }
        Ok(events)
    }

    pub(crate) fn verify_fencing(
        act: &Activation,
        lease_epoch: LeaseEpoch,
    ) -> Result<(), StoreError> {
        if act.status.lease_epoch != lease_epoch || !act.status.phase.is_active() {
            return Err(StoreError::StaleLeaseEpoch {
                activation_id: act.metadata.id.clone(),
                expected: act.status.lease_epoch.value(),
                got: lease_epoch.value(),
            });
        }
        Ok(())
    }

    pub(crate) fn load_node_in_tx(
        tx: &rusqlite::Transaction<'_>,
        node_id: &NodeId,
    ) -> Result<Option<Node>, StoreError> {
        let row: Option<(i64, String, String)> = tx
            .query_row(
                "SELECT resource_version, spec_json, status_json FROM nodes WHERE node_id = ?1",
                params![node_id.as_str()],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        match row {
            Some((rv, spec_json, status_json)) => {
                let spec: NodeSpec = serde_json::from_str(&spec_json)?;
                let status: NodeStatus = serde_json::from_str(&status_json)?;
                let mut meta = ObjectMeta::new(node_id.as_str(), ResourceVersion::new(rv as u64));
                meta.labels = spec.labels.clone();
                meta.updated_at = status.last_heartbeat_at;
                Ok(Some(Node {
                    metadata: meta,
                    spec,
                    status,
                }))
            }
            None => Ok(None),
        }
    }

    pub(crate) fn save_node_spec_in_tx(
        tx: &rusqlite::Transaction<'_>,
        node: &mut Node,
    ) -> Result<(), StoreError> {
        let rv = Self::next_resource_version(tx)?;
        node.metadata.resource_version = rv;
        node.metadata.labels = node.spec.labels.clone();
        node.status.effective_node_prompt = node.spec.effective_node_prompt();
        node.status.effective_permissions = node.spec.effective_permissions();
        node.status.effective_taints = node.spec.effective_taints();
        tx.execute(
            "UPDATE nodes SET resource_version = ?1, spec_json = ?2, status_json = ?3 WHERE node_id = ?4",
            params![
                rv.value() as i64,
                serde_json::to_string(&node.spec)?,
                serde_json::to_string(&node.status)?,
                node.metadata.id,
            ],
        )?;
        Ok(())
    }

    pub(crate) fn prune_session_permissions_against_node(
        session: &mut Session,
        node: Option<&Node>,
    ) -> bool {
        let mut changed = false;
        if let SchedulingMode::Pinned {
            node_id,
            workspace_path,
        } = &session.spec.scheduling
        {
            if let Some(n) = node.filter(|n| n.metadata.id == node_id.as_str()) {
                let raw_ws = workspace_path.to_string_lossy().into_owned();
                let norm_ws = normalize_and_resolve_workspace_path(workspace_path)
                    .to_string_lossy()
                    .into_owned();
                let ws_pol_norm = n.spec.workspace_permissions.get(&norm_ws);
                let ws_pol_raw = if raw_ws != norm_ws {
                    n.spec.workspace_permissions.get(&raw_ws)
                } else {
                    None
                };

                let mut extra_write_denies: Vec<String> = Vec::new();
                for layer in [
                    Some(&n.spec.base_permissions),
                    Some(&n.spec.granted_permissions),
                    ws_pol_norm,
                    ws_pol_raw,
                ]
                .into_iter()
                .flatten()
                {
                    if let Some(denies) = layer.file_write.as_ref().and_then(|r| r.deny.as_ref()) {
                        for d in denies {
                            if !extra_write_denies.contains(d) {
                                extra_write_denies.push(d.clone());
                            }
                        }
                    }
                }

                changed |= session
                    .spec
                    .permissions
                    .prune_redundant_with_write_denies(&extra_write_denies);
                changed |= session
                    .spec
                    .permissions
                    .prune_subsumed_by_with_write_denies(
                        &n.spec.granted_permissions,
                        &extra_write_denies,
                    );
                if let Some(ws_pol) = ws_pol_norm {
                    changed |= session
                        .spec
                        .permissions
                        .prune_subsumed_by_with_write_denies(ws_pol, &extra_write_denies);
                }
                if let Some(ws_pol) = ws_pol_raw {
                    changed |= session
                        .spec
                        .permissions
                        .prune_subsumed_by_with_write_denies(ws_pol, &extra_write_denies);
                }
                return changed;
            }
        }
        session.spec.permissions.prune_redundant()
    }

    pub(crate) fn prune_session_permissions_in_tx(
        tx: &rusqlite::Transaction<'_>,
        session: &mut Session,
        preloaded_node: Option<&Node>,
    ) -> Result<bool, StoreError> {
        if let SchedulingMode::Pinned { node_id, .. } = &session.spec.scheduling {
            if let Some(n) = preloaded_node.filter(|n| n.metadata.id == node_id.as_str()) {
                return Ok(Self::prune_session_permissions_against_node(
                    session,
                    Some(n),
                ));
            }
            let loaded = Self::load_node_in_tx(tx, node_id)?;
            return Ok(Self::prune_session_permissions_against_node(
                session,
                loaded.as_ref(),
            ));
        }
        Ok(session.spec.permissions.prune_redundant())
    }

    pub(crate) fn prune_node_and_pinned_sessions_in_tx(
        tx: &rusqlite::Transaction<'_>,
        node: &mut Node,
        mut current_session: Option<&mut Session>,
        force_save_node: bool,
    ) -> Result<(), StoreError> {
        let mut node_write_denies: Vec<String> = Vec::new();
        for layer in [&node.spec.base_permissions, &node.spec.granted_permissions] {
            if let Some(denies) = layer.file_write.as_ref().and_then(|r| r.deny.as_ref()) {
                for d in denies {
                    if !node_write_denies.contains(d) {
                        node_write_denies.push(d.clone());
                    }
                }
            }
        }
        let mut node_changed = node
            .spec
            .granted_permissions
            .prune_redundant_with_write_denies(&node_write_denies);
        for ws_pol in node.spec.workspace_permissions.values_mut() {
            node_changed |= ws_pol.prune_subsumed_by_with_write_denies(
                &node.spec.granted_permissions,
                &node_write_denies,
            );
        }
        let ws_before = node.spec.workspace_permissions.len();
        node.spec
            .workspace_permissions
            .retain(|_, pol| !pol.is_empty());
        if node.spec.workspace_permissions.len() != ws_before {
            node_changed = true;
        }

        if force_save_node || node_changed {
            Self::save_node_spec_in_tx(tx, node)?;
        }

        let open_pinned_ids: Vec<String> = {
            let mut stmt = tx.prepare(
                "SELECT session_id FROM sessions
                 WHERE scheduling_mode = 'pinned'
                   AND bound_node_id = ?1
                   AND json_extract(status_json, '$.phase') = 'open'",
            )?;
            let rows = stmt.query_map(params![node.metadata.id.as_str()], |r| r.get(0))?;
            let mut ids = Vec::new();
            for r in rows {
                ids.push(r?);
            }
            ids
        };

        for sid_str in open_pinned_ids {
            if let Some(cur) = current_session.as_deref_mut() {
                if cur.metadata.id == sid_str {
                    Self::prune_session_permissions_against_node(cur, Some(node));
                    continue;
                }
            }
            let sid = SessionId::new(sid_str);
            if let Some(mut sess) = Self::load_session_in_tx(tx, &sid)? {
                if Self::prune_session_permissions_against_node(&mut sess, Some(node)) {
                    Self::save_session_in_tx(tx, &mut sess)?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn load_session_in_tx(
        tx: &rusqlite::Transaction<'_>,
        session_id: &SessionId,
    ) -> Result<Option<Session>, StoreError> {
        Self::load_session_from_conn(tx, session_id)
    }

    pub(crate) fn load_session_from_conn(
        conn: &Connection,
        session_id: &SessionId,
    ) -> Result<Option<Session>, StoreError> {
        let row: Option<(i64, i64, String, String, String, String, String)> = conn
            .query_row(
                "SELECT generation, resource_version, created_at, updated_at, labels_json, spec_json, status_json
                 FROM sessions WHERE session_id = ?1",
                params![session_id.as_str()],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                    ))
                },
            )
            .optional()?;
        match row {
            Some((gen, rv, created_str, updated_str, labels_json, spec_json, status_json)) => {
                let labels: BTreeMap<String, String> =
                    serde_json::from_str(&labels_json).unwrap_or_default();
                let mut status: SessionStatus = serde_json::from_str(&status_json)?;
                status.ancestor_session_ids = Self::resolve_recent_ancestor_session_ids(
                    conn,
                    session_id,
                    &status,
                    MAX_ANCESTOR_TMP_SESSIONS,
                )?;
                Ok(Some(Session {
                    metadata: ObjectMeta {
                        id: session_id.to_string(),
                        generation: Generation::new(gen as u64),
                        resource_version: ResourceVersion::new(rv as u64),
                        created_at: DateTime::parse_from_rfc3339(&created_str)
                            .map(|d| d.with_timezone(&Utc))
                            .unwrap_or_else(|_| Utc::now()),
                        updated_at: DateTime::parse_from_rfc3339(&updated_str)
                            .map(|d| d.with_timezone(&Utc))
                            .unwrap_or_else(|_| Utc::now()),
                        labels,
                    },
                    spec: serde_json::from_str(&spec_json)?,
                    status,
                }))
            }
            None => Ok(None),
        }
    }

    pub(crate) fn resolve_recent_ancestor_session_ids(
        conn: &Connection,
        session_id: &SessionId,
        status: &SessionStatus,
        limit: usize,
    ) -> Result<Vec<SessionId>, StoreError> {
        if limit == 0 || status.compaction.role != SessionRole::Working {
            return Ok(Vec::new());
        }

        let mut visited = HashSet::new();
        visited.insert(session_id.as_str().to_string());
        let mut queue = VecDeque::new();

        let enqueue_parents = |sid: &str,
                               st: Option<&SessionStatus>,
                               visited: &mut HashSet<String>,
                               queue: &mut VecDeque<String>|
         -> Result<(), StoreError> {
            if let Some(comp_from) =
                st.and_then(|s| s.compaction.compacted_from_session_id.as_ref())
            {
                let pid = comp_from.as_str().to_string();
                if visited.insert(pid.clone()) {
                    queue.push_back(pid);
                }
            }
            let mut stmt = conn.prepare(
                "SELECT source_session_id FROM session_sources
                 WHERE child_session_id = ?1 AND source_kind = 'continued_from'
                 ORDER BY source_order ASC",
            )?;
            let rows = stmt.query_map(params![sid], |r| r.get::<_, String>(0))?;
            for row in rows {
                let pid = row?;
                if visited.insert(pid.clone()) {
                    queue.push_back(pid);
                }
            }
            Ok(())
        };

        enqueue_parents(session_id.as_str(), Some(status), &mut visited, &mut queue)?;

        let mut out = Vec::new();
        while let Some(anc_id) = queue.pop_front() {
            let anc_status_json: Option<String> = conn
                .query_row(
                    "SELECT status_json FROM sessions WHERE session_id = ?1",
                    params![&anc_id],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(raw_status) = anc_status_json else {
                continue;
            };
            let anc_status: SessionStatus = serde_json::from_str(&raw_status)?;
            if anc_status.compaction.role != SessionRole::Working {
                continue;
            }
            out.push(SessionId::new(anc_id.clone()));
            if out.len() >= limit {
                break;
            }
            enqueue_parents(&anc_id, Some(&anc_status), &mut visited, &mut queue)?;
        }

        Ok(out)
    }

    pub(crate) fn save_session_in_tx(
        tx: &rusqlite::Transaction<'_>,
        session: &mut Session,
    ) -> Result<(), StoreError> {
        let rv = Self::next_resource_version(tx)?;
        session.metadata.resource_version = rv;
        session.metadata.updated_at = Utc::now();
        tx.execute(
            "UPDATE sessions SET
                generation = ?1,
                resource_version = ?2,
                bound_node_id = ?3,
                updated_at = ?4,
                labels_json = ?5,
                spec_json = ?6,
                status_json = ?7
             WHERE session_id = ?8",
            params![
                session.metadata.generation.value() as i64,
                rv.value() as i64,
                session.status.bound_node_id.as_ref().map(|n| n.as_str()),
                session.metadata.updated_at.to_rfc3339(),
                serde_json::to_string(&session.metadata.labels)?,
                serde_json::to_string(&session.spec)?,
                serde_json::to_string(&session.status)?,
                session.metadata.id,
            ],
        )?;
        Ok(())
    }

    pub(crate) fn load_activation_in_tx(
        tx: &rusqlite::Transaction<'_>,
        activation_id: &ActivationId,
    ) -> Result<Option<Activation>, StoreError> {
        Self::load_activation_from_conn(tx, activation_id)
    }

    pub(crate) fn load_activation_from_conn(
        conn: &Connection,
        activation_id: &ActivationId,
    ) -> Result<Option<Activation>, StoreError> {
        let row: Option<(i64, i64, String, String, String, String)> = conn
            .query_row(
                "SELECT generation, resource_version, created_at, updated_at, spec_json, status_json
                 FROM activations WHERE activation_id = ?1",
                params![activation_id.as_str()],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ))
                },
            )
            .optional()?;
        match row {
            Some((gen, rv, created_str, updated_str, spec_json, status_json)) => {
                Ok(Some(Activation {
                    metadata: ObjectMeta {
                        id: activation_id.to_string(),
                        generation: Generation::new(gen as u64),
                        resource_version: ResourceVersion::new(rv as u64),
                        created_at: DateTime::parse_from_rfc3339(&created_str)
                            .map(|d| d.with_timezone(&Utc))
                            .unwrap_or_else(|_| Utc::now()),
                        updated_at: DateTime::parse_from_rfc3339(&updated_str)
                            .map(|d| d.with_timezone(&Utc))
                            .unwrap_or_else(|_| Utc::now()),
                        labels: BTreeMap::new(),
                    },
                    spec: serde_json::from_str(&spec_json)?,
                    status: serde_json::from_str(&status_json)?,
                }))
            }
            None => Ok(None),
        }
    }

    pub(crate) fn save_activation_in_tx(
        tx: &rusqlite::Transaction<'_>,
        act: &mut Activation,
    ) -> Result<(), StoreError> {
        let rv = Self::next_resource_version(tx)?;
        act.metadata.resource_version = rv;
        act.metadata.updated_at = Utc::now();
        let phase_str = match act.status.phase {
            ActivationPhase::Queued => "queued",
            ActivationPhase::Scheduled => "scheduled",
            ActivationPhase::Running => "running",
            ActivationPhase::WaitingForInteraction => "waiting_for_interaction",
            ActivationPhase::Cancelling => "cancelling",
            ActivationPhase::Succeeded => "succeeded",
            ActivationPhase::Failed => "failed",
            ActivationPhase::Cancelled => "cancelled",
            ActivationPhase::Interrupted => "interrupted",
        };
        tx.execute(
            "UPDATE activations SET
                generation = ?1,
                resource_version = ?2,
                phase = ?3,
                assigned_node = ?4,
                lease_epoch = ?5,
                updated_at = ?6,
                spec_json = ?7,
                status_json = ?8
             WHERE activation_id = ?9",
            params![
                act.metadata.generation.value() as i64,
                rv.value() as i64,
                phase_str,
                act.status.assigned_node.as_ref().map(|n| n.as_str()),
                act.status.lease_epoch.value() as i64,
                act.metadata.updated_at.to_rfc3339(),
                serde_json::to_string(&act.spec)?,
                serde_json::to_string(&act.status)?,
                act.metadata.id,
            ],
        )?;
        Ok(())
    }
}
