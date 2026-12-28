pub mod http;
pub mod tunnel;

use crate::extension_catalog::{ClusterExtensionCatalog, ExtensionCatalogError};
use crate::extensions::ApiServerExtensions;
use crate::models::ClusterModelCatalog;
use crate::store::{ReconcileNotice, ScheduledDispatch, SqliteStore, StoreError};
use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{delete, get, patch, post},
    Json, Router,
};
use chrono::Utc;
use ragents_protocol::*;
use serde_json::json;
use std::{
    collections::{HashMap, VecDeque},
    net::SocketAddr,
    sync::{atomic::AtomicU64, Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use tower_http::compression::{
    predicate::{DefaultPredicate, NotForContentType, Predicate},
    CompressionLayer,
};

pub const DEFAULT_LEASE_TTL_MS: u64 = 30_000;
const TUNNEL_REPLY_CACHE_MAX_ENTRIES: usize = 4096;
const TUNNEL_REPLY_CACHE_TTL: Duration = Duration::from_secs(15 * 60);

#[derive(Default)]
pub(crate) struct TunnelReplyCache {
    order: VecDeque<String>,
    entries: HashMap<String, (Instant, ServerToDaemonMessage)>,
}

impl TunnelReplyCache {
    fn purge_expired(&mut self, now: Instant) {
        while let Some(front) = self.order.front() {
            let expired = self
                .entries
                .get(front)
                .map(|(ts, _)| now.duration_since(*ts) > TUNNEL_REPLY_CACHE_TTL)
                .unwrap_or(true);
            if expired {
                let key = self.order.pop_front().unwrap();
                self.entries.remove(&key);
            } else {
                break;
            }
        }
        while self.entries.len() > TUNNEL_REPLY_CACHE_MAX_ENTRIES {
            if let Some(key) = self.order.pop_front() {
                self.entries.remove(&key);
            } else {
                break;
            }
        }
    }

    pub(crate) fn get(&mut self, request_id: &str) -> Option<ServerToDaemonMessage> {
        if request_id.is_empty() {
            return None;
        }
        let now = Instant::now();
        self.purge_expired(now);
        self.entries.get(request_id).map(|(_, msg)| msg.clone())
    }

    pub(crate) fn insert(&mut self, request_id: String, reply: ServerToDaemonMessage) {
        if request_id.is_empty() {
            return;
        }
        let now = Instant::now();
        if !self.entries.contains_key(&request_id) {
            self.order.push_back(request_id.clone());
        }
        self.entries.insert(request_id, (now, reply));
        self.purge_expired(now);
    }
}

#[derive(Clone)]
pub(crate) struct DaemonPeerConnection {
    pub(crate) conn_id: u64,
    pub(crate) out_tx: mpsc::UnboundedSender<ServerToDaemonMessage>,
    pub(crate) cancel: CancellationToken,
}

#[derive(Clone)]
pub struct ApiServerState {
    pub store: SqliteStore,
    pub lease_ttl_ms: u64,
    pub extensions: ApiServerExtensions,
    pub model_catalog: Arc<ClusterModelCatalog>,
    pub extension_catalog: Arc<ClusterExtensionCatalog>,
    pub(crate) daemon_peers: Arc<Mutex<HashMap<NodeId, DaemonPeerConnection>>>,
    pub(crate) next_tunnel_conn_id: Arc<AtomicU64>,
    pub(crate) pending_node_ext:
        Arc<Mutex<HashMap<String, oneshot::Sender<NodeExtensionCallResponse>>>>,
    pub(crate) pending_list_processes:
        Arc<Mutex<HashMap<String, oneshot::Sender<ListSessionProcessesResponse>>>>,
    pub(crate) pending_stop_process:
        Arc<Mutex<HashMap<String, oneshot::Sender<StopSessionProcessResponse>>>>,
    pub(crate) tunnel_reply_cache: Arc<Mutex<TunnelReplyCache>>,
    pub(crate) shutdown: CancellationToken,
}

impl ApiServerState {
    pub fn new(store: SqliteStore, lease_ttl_ms: u64) -> Self {
        Self::new_with_catalog(
            store,
            lease_ttl_ms,
            Arc::new(ClusterModelCatalog::from_env()),
        )
    }

    pub fn new_with_catalog(
        store: SqliteStore,
        lease_ttl_ms: u64,
        model_catalog: Arc<ClusterModelCatalog>,
    ) -> Self {
        model_catalog.sync_into_store_with_ttl(&store, lease_ttl_ms);
        let state = Self {
            store,
            lease_ttl_ms,
            extensions: ApiServerExtensions::default(),
            model_catalog,
            extension_catalog: Arc::new(ClusterExtensionCatalog::new()),
            daemon_peers: Arc::new(Mutex::new(HashMap::new())),
            next_tunnel_conn_id: Arc::new(AtomicU64::new(0)),
            pending_node_ext: Arc::new(Mutex::new(HashMap::new())),
            pending_list_processes: Arc::new(Mutex::new(HashMap::new())),
            pending_stop_process: Arc::new(Mutex::new(HashMap::new())),
            tunnel_reply_cache: Arc::new(Mutex::new(TunnelReplyCache::default())),
            shutdown: CancellationToken::new(),
        };
        state.spawn_background_workers();
        state
    }

    pub fn with_extensions(mut self, extensions: ApiServerExtensions) -> Self {
        self.extensions = extensions;
        self
    }

    pub fn with_model_catalog(mut self, model_catalog: Arc<ClusterModelCatalog>) -> Self {
        model_catalog.sync_into_store_with_ttl(&self.store, self.lease_ttl_ms);
        self.model_catalog = model_catalog;
        self
    }

    pub async fn seed_extensions_from_config(&self) -> Result<(), ExtensionCatalogError> {
        let cfg = self.model_catalog.extensions_config().clone();
        self.extension_catalog
            .seed_from_config(&cfg, &self.store)
            .await?;
        self.broadcast_extension_sync();
        Ok(())
    }

    pub(crate) fn push_node_config(&self, node: Node) {
        let node_id = NodeId::new(node.metadata.id.clone());
        let maybe_tx = self
            .daemon_peers
            .lock()
            .expect("peers mutex poisoned")
            .get(&node_id)
            .map(|p| p.out_tx.clone());
        if let Some(tx) = maybe_tx {
            let _ = tx.send(ServerToDaemonMessage::SyncNodeConfig {
                node: Box::new(node),
            });
        }
    }

    pub(crate) fn broadcast_extension_sync(&self) {
        let Ok((revision, per_node)) = self.store.collect_all_node_sync_artifacts() else {
            return;
        };
        let peers = self.daemon_peers.lock().expect("peers mutex poisoned");
        for (node_id, effective_interceptors, artifacts) in per_node {
            if let Some(peer) = peers.get(&node_id) {
                let _ = peer
                    .out_tx
                    .send(ServerToDaemonMessage::SyncClusterExtensions {
                        revision,
                        artifacts,
                        effective_interceptors,
                    });
            }
        }
    }

    fn spawn_background_workers(&self) {
        let mut dispatch_rx = self.store.subscribe_dispatches();
        let peers_for_dispatch = self.daemon_peers.clone();
        let catalog_for_dispatch = self.model_catalog.clone();
        let store_for_dispatch = self.store.clone();
        tokio::spawn(async move {
            while let Ok(ScheduledDispatch {
                node_id,
                session,
                activation,
                lease_epoch,
                cluster_system_prompt,
                node,
                effective_extensions,
            }) = dispatch_rx.recv().await
            {
                let target_model = activation
                    .spec
                    .model_override
                    .as_ref()
                    .map(|m| m.name.as_str())
                    .or_else(|| session.mut_spec.model.as_ref().map(|m| m.name.as_str()));
                let cluster_default_model = catalog_for_dispatch
                    .effective_default_model_for_store(Some(&store_for_dispatch));
                let cluster_model_provider = catalog_for_dispatch
                    .resolve_provider_for_store(Some(&store_for_dispatch), target_model);
                let maybe_tx = peers_for_dispatch
                    .lock()
                    .expect("peers mutex poisoned")
                    .get(&node_id)
                    .map(|p| p.out_tx.clone());
                if let Some(tx) = maybe_tx {
                    let _ = tx.send(ServerToDaemonMessage::DispatchActivation {
                        session: Box::new(session),
                        activation: Box::new(activation),
                        lease_epoch,
                        cluster_system_prompt,
                        node: Box::new(node),
                        cluster_default_model,
                        cluster_model_provider,
                        effective_extensions,
                    });
                }
            }
        });

        let mut reconcile_rx = self.store.subscribe_reconciles();
        let peers_for_reconcile = self.daemon_peers.clone();
        tokio::spawn(async move {
            while let Ok(ReconcileNotice {
                node_id,
                session_id,
                activation_id,
                lease_epoch,
                desired_phase,
                interaction_responses,
            }) = reconcile_rx.recv().await
            {
                let maybe_tx = peers_for_reconcile
                    .lock()
                    .expect("peers mutex poisoned")
                    .get(&node_id)
                    .map(|p| p.out_tx.clone());
                if let Some(tx) = maybe_tx {
                    let _ = tx.send(ServerToDaemonMessage::ReconcileActivation {
                        session_id,
                        activation_id,
                        lease_epoch,
                        desired_phase,
                        interaction_responses,
                    });
                }
            }
        });

        let mut event_rx = self.store.subscribe_events();
        let peers_for_cleanup = self.daemon_peers.clone();
        tokio::spawn(async move {
            while let Ok(env) = event_rx.recv().await {
                if matches!(
                    env.event,
                    SessionEvent::SessionClosed | SessionEvent::SessionArchived
                ) {
                    let senders: Vec<mpsc::UnboundedSender<ServerToDaemonMessage>> =
                        peers_for_cleanup
                            .lock()
                            .expect("peers mutex poisoned")
                            .values()
                            .map(|p| p.out_tx.clone())
                            .collect();
                    for tx in senders {
                        let _ = tx.send(ServerToDaemonMessage::CleanupSession {
                            session_id: env.session_id.clone(),
                        });
                    }
                }
            }
        });
    }

    pub fn spawn_lease_patrol(&self, interval: Duration, cancel: CancellationToken) {
        let store = self.store.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        let _ = store.patrol_expired_leases(Utc::now());
                    }
                    _ = cancel.cancelled() => break,
                }
            }
        });
    }
}

pub fn build_router(state: ApiServerState) -> Router {
    Router::new()
        .route(
            "/api/v1/cluster",
            get(http::handle_get_cluster).patch(http::handle_patch_cluster),
        )
        .route("/api/v1/nodes", get(http::handle_list_nodes))
        .route("/api/v1/models", get(http::handle_list_models))
        .route("/api/v1/models/refresh", post(http::handle_refresh_models))
        .route(
            "/api/v1/extensions",
            get(http::handle_list_public_extensions),
        )
        .route(
            "/api/v1/cluster/extensions",
            get(http::handle_get_cluster_extensions),
        )
        .route(
            "/api/v1/cluster/extensions/install",
            post(http::handle_install_cluster_extension),
        )
        .route(
            "/api/v1/cluster/extensions/upgrade",
            post(http::handle_upgrade_cluster_extensions),
        )
        .route(
            "/api/v1/cluster/extensions/{ext_id}",
            patch(http::handle_patch_cluster_extension)
                .delete(http::handle_delete_cluster_extension),
        )
        .route(
            "/api/v1/cluster/extensions/repositories",
            get(http::handle_list_extension_repos).post(http::handle_upsert_extension_repo),
        )
        .route(
            "/api/v1/cluster/extensions/repositories/import-collection",
            post(http::handle_import_repo_collection),
        )
        .route(
            "/api/v1/cluster/extensions/repositories/{name}",
            patch(http::handle_rename_extension_repo).delete(http::handle_delete_extension_repo),
        )
        .route(
            "/api/v1/cluster/interceptors",
            post(http::handle_upsert_cluster_interceptor),
        )
        .route(
            "/api/v1/cluster/interceptors/{ic_id}",
            delete(http::handle_delete_cluster_interceptor),
        )
        .route(
            "/api/v1/nodes/{node_id}",
            get(http::handle_get_node)
                .patch(http::handle_patch_node)
                .delete(http::handle_delete_node),
        )
        .route(
            "/api/v1/nodes/{node_id}/extensions/call",
            post(http::handle_node_extension_call),
        )
        .route(
            "/api/v1/sessions",
            post(http::handle_create_session).get(http::handle_list_sessions),
        )
        .route(
            "/api/v1/sessions/{session_id}",
            get(http::handle_get_session).patch(http::handle_patch_session),
        )
        .route(
            "/api/v1/sessions/{session_id}/context",
            get(http::handle_get_session_context),
        )
        .route(
            "/api/v1/sessions/{session_id}/workspace-history",
            post(http::handle_query_workspace_session_history),
        )
        .route(
            "/api/v1/sessions/{session_id}/activations",
            get(http::handle_list_session_activations),
        )
        .route(
            "/api/v1/sessions/{session_id}/queues",
            get(http::handle_list_session_queues),
        )
        .route(
            "/api/v1/sessions/{session_id}/queues/{target}",
            post(http::handle_enqueue_session_message)
                .delete(http::handle_withdraw_session_queue_message),
        )
        .route(
            "/api/v1/sessions/{session_id}/resume",
            post(http::handle_resume_session),
        )
        .route(
            "/api/v1/sessions/{session_id}/processes",
            get(http::handle_list_session_processes),
        )
        .route(
            "/api/v1/sessions/{session_id}/processes/{process_id}/stop",
            post(http::handle_stop_session_process),
        )
        .route(
            "/api/v1/activations/{activation_id}",
            get(http::handle_get_activation).patch(http::handle_patch_activation),
        )
        .route("/api/v1/events", get(http::handle_read_events))
        .route("/api/v1/watch", get(http::handle_watch_events))
        .route("/api/v1/daemon/tunnel", get(tunnel::handle_daemon_tunnel))
        .route(
            "/api/v1/daemon/sessions/{session_id}/context",
            get(http::handle_get_daemon_session_context),
        )
        .with_state(state)
        .layer(CompressionLayer::new().compress_when(
            DefaultPredicate::new().and(NotForContentType::new("text/event-stream")),
        ))
}

fn spawn_server_housekeeping(state: &ApiServerState, cancel: &CancellationToken) {
    let patrol_interval = Duration::from_millis((state.lease_ttl_ms / 3).max(500));
    state.spawn_lease_patrol(patrol_interval, cancel.clone());
    let state_shutdown = state.shutdown.clone();
    let cancel_for_ws = cancel.clone();
    tokio::spawn(async move {
        cancel_for_ws.cancelled().await;
        state_shutdown.cancel();
    });
}

pub async fn serve_tcp(
    listener: TcpListener,
    state: ApiServerState,
    cancel: CancellationToken,
) -> anyhow::Result<SocketAddr> {
    let addr = listener.local_addr()?;
    spawn_server_housekeeping(&state, &cancel);
    let app = build_router(state);
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                cancel.cancelled().await;
            })
            .await;
    });
    Ok(addr)
}

#[cfg(unix)]
pub async fn serve_uds(
    listener: tokio::net::UnixListener,
    state: ApiServerState,
    cancel: CancellationToken,
) -> anyhow::Result<()> {
    spawn_server_housekeeping(&state, &cancel);
    let app = build_router(state);
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                cancel.cancelled().await;
            })
            .await;
    });
    Ok(())
}

pub(crate) enum ApiError {
    Store(StoreError),
    Catalog(ExtensionCatalogError),
    Http(StatusCode, String),
}

impl From<StoreError> for ApiError {
    fn from(value: StoreError) -> Self {
        Self::Store(value)
    }
}

impl From<ExtensionCatalogError> for ApiError {
    fn from(value: ExtensionCatalogError) -> Self {
        Self::Catalog(value)
    }
}

impl From<(StatusCode, String)> for ApiError {
    fn from((code, msg): (StatusCode, String)) -> Self {
        Self::Http(code, msg)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        match self {
            Self::Store(err) => {
                let status = match &err {
                    StoreError::NotFound(_) => StatusCode::NOT_FOUND,
                    StoreError::Forbidden(_) => StatusCode::FORBIDDEN,
                    StoreError::Validation(_) => StatusCode::BAD_REQUEST,
                    StoreError::Conflict(_)
                    | StoreError::StaleLeaseEpoch { .. }
                    | StoreError::UnsupportedModelOnNode { .. } => StatusCode::CONFLICT,
                    StoreError::Sqlite(_) | StoreError::Json(_) => {
                        StatusCode::INTERNAL_SERVER_ERROR
                    }
                };
                let body = Json(json!({
                    "error": err.to_string(),
                }));
                (status, body).into_response()
            }
            Self::Catalog(err) => {
                let status = match &err {
                    ExtensionCatalogError::Store(StoreError::NotFound(_)) => StatusCode::NOT_FOUND,
                    ExtensionCatalogError::Store(StoreError::Conflict(_)) => StatusCode::CONFLICT,
                    ExtensionCatalogError::Store(StoreError::Forbidden(_)) => StatusCode::FORBIDDEN,
                    ExtensionCatalogError::Store(StoreError::Sqlite(_))
                    | ExtensionCatalogError::Store(StoreError::Json(_)) => {
                        StatusCode::INTERNAL_SERVER_ERROR
                    }
                    ExtensionCatalogError::Fetch(_) => StatusCode::BAD_GATEWAY,
                    ExtensionCatalogError::Store(StoreError::Validation(_))
                    | ExtensionCatalogError::Store(StoreError::StaleLeaseEpoch { .. })
                    | ExtensionCatalogError::Store(StoreError::UnsupportedModelOnNode { .. })
                    | ExtensionCatalogError::Validation(_)
                    | ExtensionCatalogError::Parse(_)
                    | ExtensionCatalogError::BadRequest(_) => StatusCode::BAD_REQUEST,
                };
                let body = Json(json!({
                    "error": err.to_string(),
                }));
                (status, body).into_response()
            }
            Self::Http(status, msg) => {
                let body = Json(json!({
                    "error": msg,
                }));
                (status, body).into_response()
            }
        }
    }
}
