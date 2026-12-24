use super::{ApiError, ApiServerState};
use crate::store::StoreError;
use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::sse::{Event as SseEvent, KeepAlive, Sse},
    Json,
};
use futures::Stream;
use ragents_protocol::*;
use std::convert::Infallible;
use tokio::sync::mpsc;

pub(crate) async fn handle_list_nodes(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
) -> Result<Json<Vec<Node>>, ApiError> {
    state
        .extensions
        .authenticate(AuthScope::ClientHttp, "GET", "/api/v1/nodes", &headers)
        .await?;
    let nodes = state.store.list_nodes()?;
    Ok(Json(nodes))
}

pub(crate) async fn handle_list_models(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
) -> Result<Json<ClusterModelsResponse>, ApiError> {
    state
        .extensions
        .authenticate(AuthScope::ClientHttp, "GET", "/api/v1/models", &headers)
        .await?;
    let catalog = state.model_catalog.list_models(&state.store)?;
    Ok(Json(catalog))
}

pub(crate) async fn handle_refresh_models(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
) -> Result<Json<ClusterModelsResponse>, ApiError> {
    let principal = state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "POST",
            "/api/v1/models/refresh",
            &headers,
        )
        .await?;
    require_non_agent_principal(&principal)?;
    let catalog = state
        .model_catalog
        .refresh(Some(&state.store))
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;
    Ok(Json(catalog))
}

pub(crate) async fn handle_get_node(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
) -> Result<Json<Node>, ApiError> {
    state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "GET",
            &format!("/api/v1/nodes/{node_id}"),
            &headers,
        )
        .await?;
    let id = NodeId::new(node_id);
    let node = state
        .store
        .get_node(&id)?
        .ok_or_else(|| StoreError::NotFound(format!("node {id}")))?;
    Ok(Json(node))
}

pub(crate) async fn handle_patch_node(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
    Json(patch): Json<PatchNodeSpecRequest>,
) -> Result<Json<Node>, ApiError> {
    let principal = state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "PATCH",
            &format!("/api/v1/nodes/{node_id}"),
            &headers,
        )
        .await?;
    require_non_agent_principal(&principal)?;
    let ext_changed = patch.extra_extensions.is_some()
        || patch.extension_overrides.is_some()
        || patch.extra_interceptors.is_some()
        || patch.interceptor_overrides.is_some();
    let id = NodeId::new(node_id);
    let updated = state.store.patch_node(&id, patch)?;
    if ext_changed {
        state.broadcast_extension_sync();
    }
    Ok(Json(updated))
}

fn require_non_agent_principal(principal: &Principal) -> Result<(), ApiError> {
    if principal.roles.iter().any(|r| r == "agent") {
        return Err(StoreError::Forbidden(
            "agent callers cannot invoke cluster, node, or session write endpoints".to_string(),
        )
        .into());
    }
    Ok(())
}

pub(crate) async fn handle_list_public_extensions(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
) -> Result<Json<Vec<ClusterExtensionPublicInfo>>, ApiError> {
    state
        .extensions
        .authenticate(AuthScope::ClientHttp, "GET", "/api/v1/extensions", &headers)
        .await?;
    Ok(Json(state.store.list_public_cluster_extensions()?))
}

pub(crate) async fn handle_get_cluster_extensions(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
) -> Result<Json<ClusterExtensionsSnapshot>, ApiError> {
    let principal = state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "GET",
            "/api/v1/cluster/extensions",
            &headers,
        )
        .await?;
    require_non_agent_principal(&principal)?;
    Ok(Json(state.store.get_cluster_extensions_snapshot()?))
}

pub(crate) async fn handle_install_cluster_extension(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Json(req): Json<InstallClusterExtensionRequest>,
) -> Result<Json<InstallClusterExtensionResponse>, ApiError> {
    let principal = state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "POST",
            "/api/v1/cluster/extensions/install",
            &headers,
        )
        .await?;
    require_non_agent_principal(&principal)?;
    let resp = state
        .extension_catalog
        .install_extension(&state.store, req)
        .await?;
    state.broadcast_extension_sync();
    Ok(Json(resp))
}

pub(crate) async fn handle_upgrade_cluster_extensions(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Json(req): Json<UpgradeClusterExtensionRequest>,
) -> Result<Json<UpgradeClusterExtensionResponse>, ApiError> {
    let principal = state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "POST",
            "/api/v1/cluster/extensions/upgrade",
            &headers,
        )
        .await?;
    require_non_agent_principal(&principal)?;
    let resp = state
        .extension_catalog
        .upgrade_extensions(&state.store, req)
        .await?;
    if !resp.upgraded.is_empty() {
        state.broadcast_extension_sync();
    }
    Ok(Json(resp))
}

pub(crate) async fn handle_patch_cluster_extension(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Path(ext_id): Path<String>,
    Json(patch): Json<PatchClusterExtensionRequest>,
) -> Result<Json<ClusterExtensionSpec>, ApiError> {
    let principal = state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "PATCH",
            &format!("/api/v1/cluster/extensions/{ext_id}"),
            &headers,
        )
        .await?;
    require_non_agent_principal(&principal)?;
    let id = CanonicalExtensionId::parse(&ext_id)
        .map_err(|e| ApiError::Store(StoreError::Validation(e)))?;
    let (spec, _) = state.store.patch_cluster_extension(&id, patch)?;
    state.broadcast_extension_sync();
    Ok(Json(spec))
}

pub(crate) async fn handle_delete_cluster_extension(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Path(ext_id): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let principal = state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "DELETE",
            &format!("/api/v1/cluster/extensions/{ext_id}"),
            &headers,
        )
        .await?;
    require_non_agent_principal(&principal)?;
    let id = CanonicalExtensionId::parse(&ext_id)
        .map_err(|e| ApiError::Store(StoreError::Validation(e)))?;
    let (deleted, revision) = state.store.delete_cluster_extension(&id)?;
    if deleted {
        state.broadcast_extension_sync();
    }
    Ok(Json(serde_json::json!({
        "ok": true,
        "deleted": deleted,
        "revision": revision,
    })))
}

pub(crate) async fn handle_list_extension_repos(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
) -> Result<Json<Vec<ExtensionRepoEntry>>, ApiError> {
    let principal = state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "GET",
            "/api/v1/cluster/extensions/repositories",
            &headers,
        )
        .await?;
    require_non_agent_principal(&principal)?;
    Ok(Json(state.store.list_extension_repos()?))
}

pub(crate) async fn handle_upsert_extension_repo(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Json(req): Json<UpsertExtensionRepoRequest>,
) -> Result<Json<Vec<ExtensionRepoEntry>>, ApiError> {
    let principal = state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "POST",
            "/api/v1/cluster/extensions/repositories",
            &headers,
        )
        .await?;
    require_non_agent_principal(&principal)?;
    let repos = state.store.upsert_extension_repo(ExtensionRepoEntry {
        name: req.name,
        index_url: req.index_url,
        enabled: req.enabled,
        allow: req.allow,
        deny: req.deny,
    })?;
    Ok(Json(repos))
}

pub(crate) async fn handle_rename_extension_repo(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Path(name): Path<String>,
    Json(req): Json<RenameExtensionRepoRequest>,
) -> Result<Json<Vec<ExtensionRepoEntry>>, ApiError> {
    let principal = state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "PATCH",
            &format!("/api/v1/cluster/extensions/repositories/{name}"),
            &headers,
        )
        .await?;
    require_non_agent_principal(&principal)?;
    Ok(Json(
        state.store.rename_extension_repo(&name, &req.new_name)?,
    ))
}

pub(crate) async fn handle_delete_extension_repo(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let principal = state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "DELETE",
            &format!("/api/v1/cluster/extensions/repositories/{name}"),
            &headers,
        )
        .await?;
    require_non_agent_principal(&principal)?;
    let deleted = state.store.delete_extension_repo(&name)?;
    Ok(Json(serde_json::json!({
        "ok": true,
        "deleted": deleted,
    })))
}

pub(crate) async fn handle_import_repo_collection(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Json(req): Json<ImportRepoCollectionRequest>,
) -> Result<Json<Vec<ExtensionRepoEntry>>, ApiError> {
    let principal = state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "POST",
            "/api/v1/cluster/extensions/repositories/import-collection",
            &headers,
        )
        .await?;
    require_non_agent_principal(&principal)?;
    let collection = if let Some(coll) = req.collection {
        coll
    } else if let Some(url) = req.collection_url {
        state.extension_catalog.fetch_collection(&url).await?
    } else {
        return Err(ApiError::Http(
            StatusCode::BAD_REQUEST,
            "import-collection requires either 'collection' or 'collection_url'".to_string(),
        ));
    };
    let repos = state
        .store
        .import_repo_collection(collection, req.replace)?;
    Ok(Json(repos))
}

pub(crate) async fn handle_upsert_cluster_interceptor(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Json(req): Json<UpsertClusterInterceptorRequest>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let principal = state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "POST",
            "/api/v1/cluster/interceptors",
            &headers,
        )
        .await?;
    require_non_agent_principal(&principal)?;
    let (interceptor, revision) = state
        .extension_catalog
        .upsert_interceptor(&state.store, req)
        .await?;
    state.broadcast_extension_sync();
    Ok(Json(serde_json::json!({
        "interceptor": interceptor,
        "revision": revision,
    })))
}

pub(crate) async fn handle_delete_cluster_interceptor(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Path(ic_id): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let principal = state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "DELETE",
            &format!("/api/v1/cluster/interceptors/{ic_id}"),
            &headers,
        )
        .await?;
    require_non_agent_principal(&principal)?;
    let (deleted, revision) = state.store.delete_cluster_interceptor(&ic_id)?;
    if deleted {
        state.broadcast_extension_sync();
    }
    Ok(Json(serde_json::json!({
        "ok": true,
        "deleted": deleted,
        "revision": revision,
    })))
}

pub(crate) async fn handle_delete_node(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let principal = state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "DELETE",
            &format!("/api/v1/nodes/{node_id}"),
            &headers,
        )
        .await?;
    require_non_agent_principal(&principal)?;
    let id = NodeId::new(node_id);
    let deleted = state.store.delete_node(&id)?;
    if let Some(peer) = state
        .daemon_peers
        .lock()
        .expect("peers mutex poisoned")
        .remove(&id)
    {
        peer.cancel.cancel();
    }
    Ok(Json(serde_json::json!({
        "ok": true,
        "deleted_node": deleted,
    })))
}

pub(crate) async fn handle_node_extension_call(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
    Json(req): Json<NodeExtensionCallRequest>,
) -> Result<Json<NodeExtensionCallResponse>, ApiError> {
    let principal = state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "POST",
            &format!("/api/v1/nodes/{node_id}/extensions/call"),
            &headers,
        )
        .await?;
    require_non_agent_principal(&principal)?;
    let id = NodeId::new(node_id);
    let _node = state
        .store
        .get_node(&id)?
        .ok_or_else(|| StoreError::NotFound(format!("node {id}")))?;

    let maybe_tx = state
        .daemon_peers
        .lock()
        .expect("peers mutex poisoned")
        .get(&id)
        .map(|p| p.out_tx.clone());
    let Some(daemon_tx) = maybe_tx else {
        return Ok(Json(NodeExtensionCallResponse {
            ok: false,
            error: Some(format!("Node '{id}' is currently offline / not connected")),
            ..Default::default()
        }));
    };

    let request_id = format!("extreq_{}", uuid::Uuid::now_v7());
    let (tx, rx) = tokio::sync::oneshot::channel();
    state
        .pending_node_ext
        .lock()
        .expect("pending_node_ext mutex poisoned")
        .insert(request_id.clone(), tx);

    if daemon_tx
        .send(ServerToDaemonMessage::NodeExtensionCall {
            request_id: request_id.clone(),
            request: req,
        })
        .is_err()
    {
        state
            .pending_node_ext
            .lock()
            .expect("pending_node_ext mutex poisoned")
            .remove(&request_id);
        return Ok(Json(NodeExtensionCallResponse {
            ok: false,
            error: Some(format!("Failed to send request to node '{id}' tunnel")),
            ..Default::default()
        }));
    }

    match tokio::time::timeout(std::time::Duration::from_secs(600), rx).await {
        Ok(Ok(resp)) => Ok(Json(resp)),
        Ok(Err(_)) => Ok(Json(NodeExtensionCallResponse {
            ok: false,
            error: Some("Node tunnel closed while waiting for extension call".to_string()),
            ..Default::default()
        })),
        Err(_) => {
            state
                .pending_node_ext
                .lock()
                .expect("pending_node_ext mutex poisoned")
                .remove(&request_id);
            Ok(Json(NodeExtensionCallResponse {
                ok: false,
                error: Some("Node extension call timed out after 600s".to_string()),
                ..Default::default()
            }))
        }
    }
}

fn resolve_session_target_node(session: &Session) -> Option<NodeId> {
    if let Some(ref bound) = session.status.bound_node_id {
        return Some(bound.clone());
    }
    match &session.spec.scheduling {
        SchedulingMode::Pinned { node_id, .. } => Some(node_id.clone()),
        SchedulingMode::Floating { .. } => None,
    }
}

pub(crate) async fn handle_list_session_processes(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
) -> Result<Json<ListSessionProcessesResponse>, ApiError> {
    state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "GET",
            &format!("/api/v1/sessions/{session_id}/processes"),
            &headers,
        )
        .await?;

    let sid = SessionId::new(session_id);
    let session = state
        .store
        .get_session(&sid)?
        .ok_or_else(|| StoreError::NotFound(format!("session {sid}")))?;
    let target_node = resolve_session_target_node(&session);
    let Some(node_id) = target_node else {
        return Ok(Json(ListSessionProcessesResponse {
            session_id: sid,
            node_id: None,
            node_online: false,
            processes: Vec::new(),
            error: None,
        }));
    };

    let daemon_tx = state
        .daemon_peers
        .lock()
        .expect("peers mutex poisoned")
        .get(&node_id)
        .map(|p| p.out_tx.clone());
    let Some(daemon_tx) = daemon_tx else {
        return Ok(Json(ListSessionProcessesResponse {
            session_id: sid,
            node_id: Some(node_id),
            node_online: false,
            processes: Vec::new(),
            error: None,
        }));
    };

    let request_id = format!("proclist_{}", uuid::Uuid::now_v7());
    let (tx, rx) = tokio::sync::oneshot::channel();
    state
        .pending_list_processes
        .lock()
        .expect("pending_list_processes mutex poisoned")
        .insert(request_id.clone(), tx);

    if daemon_tx
        .send(ServerToDaemonMessage::ListSessionProcesses {
            request_id: request_id.clone(),
            session_id: sid.clone(),
        })
        .is_err()
    {
        state
            .pending_list_processes
            .lock()
            .expect("pending_list_processes mutex poisoned")
            .remove(&request_id);
        return Ok(Json(ListSessionProcessesResponse {
            session_id: sid,
            node_id: Some(node_id),
            node_online: false,
            processes: Vec::new(),
            error: Some("Failed to send list_processes request to node tunnel".to_string()),
        }));
    }

    match tokio::time::timeout(std::time::Duration::from_secs(15), rx).await {
        Ok(Ok(resp)) => Ok(Json(resp)),
        Ok(Err(_)) => Ok(Json(ListSessionProcessesResponse {
            session_id: sid,
            node_id: Some(node_id),
            node_online: false,
            processes: Vec::new(),
            error: Some("Node tunnel closed while listing session processes".to_string()),
        })),
        Err(_) => {
            state
                .pending_list_processes
                .lock()
                .expect("pending_list_processes mutex poisoned")
                .remove(&request_id);
            Ok(Json(ListSessionProcessesResponse {
                session_id: sid,
                node_id: Some(node_id),
                node_online: false,
                processes: Vec::new(),
                error: Some("Timed out waiting for node process list".to_string()),
            }))
        }
    }
}

pub(crate) async fn handle_stop_session_process(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Path((session_id, process_id)): Path<(String, String)>,
) -> Result<Json<StopSessionProcessResponse>, ApiError> {
    let principal = state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "POST",
            &format!("/api/v1/sessions/{session_id}/processes/{process_id}/stop"),
            &headers,
        )
        .await?;
    require_non_agent_principal(&principal)?;

    let sid = SessionId::new(session_id);
    let session = state
        .store
        .get_session(&sid)?
        .ok_or_else(|| StoreError::NotFound(format!("session {sid}")))?;
    let Some(node_id) = resolve_session_target_node(&session) else {
        return Ok(Json(StopSessionProcessResponse {
            ok: false,
            process: None,
            error: Some(format!("Session {sid} is not bound to any node")),
        }));
    };

    let daemon_tx = state
        .daemon_peers
        .lock()
        .expect("peers mutex poisoned")
        .get(&node_id)
        .map(|p| p.out_tx.clone());
    let Some(daemon_tx) = daemon_tx else {
        return Ok(Json(StopSessionProcessResponse {
            ok: false,
            process: None,
            error: Some(format!(
                "Node '{node_id}' is currently offline / not connected"
            )),
        }));
    };

    let request_id = format!("procstop_{}", uuid::Uuid::now_v7());
    let (tx, rx) = tokio::sync::oneshot::channel();
    state
        .pending_stop_process
        .lock()
        .expect("pending_stop_process mutex poisoned")
        .insert(request_id.clone(), tx);

    if daemon_tx
        .send(ServerToDaemonMessage::StopSessionProcess {
            request_id: request_id.clone(),
            session_id: sid.clone(),
            process_id,
        })
        .is_err()
    {
        state
            .pending_stop_process
            .lock()
            .expect("pending_stop_process mutex poisoned")
            .remove(&request_id);
        return Ok(Json(StopSessionProcessResponse {
            ok: false,
            process: None,
            error: Some(format!(
                "Failed to send stop_process request to node '{node_id}'"
            )),
        }));
    }

    match tokio::time::timeout(std::time::Duration::from_secs(30), rx).await {
        Ok(Ok(resp)) => {
            if resp.ok {
                if let Some(ref proc_info) = resp.process {
                    if proc_info.phase != ManagedProcessPhase::Running {
                        let _ = state.store.record_session_process_exited(
                            &sid,
                            Some(&node_id),
                            proc_info.clone(),
                        );
                    }
                }
            }
            Ok(Json(resp))
        }
        Ok(Err(_)) => Ok(Json(StopSessionProcessResponse {
            ok: false,
            process: None,
            error: Some("Node tunnel closed while stopping process".to_string()),
        })),
        Err(_) => {
            state
                .pending_stop_process
                .lock()
                .expect("pending_stop_process mutex poisoned")
                .remove(&request_id);
            Ok(Json(StopSessionProcessResponse {
                ok: false,
                process: None,
                error: Some("Timed out waiting for node to stop process".to_string()),
            }))
        }
    }
}

pub(crate) async fn handle_create_session(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Json(req): Json<CreateSessionRequest>,
) -> Result<(StatusCode, Json<CreateSessionResponse>), ApiError> {
    let principal = state
        .extensions
        .authenticate(AuthScope::ClientHttp, "POST", "/api/v1/sessions", &headers)
        .await?;
    require_non_agent_principal(&principal)?;
    let (resp, _) = state.store.create_session(req)?;
    Ok((StatusCode::CREATED, Json(resp)))
}

pub(crate) async fn handle_list_sessions(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
) -> Result<Json<Vec<Session>>, ApiError> {
    state
        .extensions
        .authenticate(AuthScope::ClientHttp, "GET", "/api/v1/sessions", &headers)
        .await?;
    let sessions = state.store.list_sessions()?;
    Ok(Json(sessions))
}

pub(crate) async fn handle_get_session(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
) -> Result<Json<Session>, ApiError> {
    state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "GET",
            &format!("/api/v1/sessions/{session_id}"),
            &headers,
        )
        .await?;
    let id = SessionId::new(session_id);
    let session = state
        .store
        .get_session(&id)?
        .ok_or_else(|| StoreError::NotFound(format!("session {id}")))?;
    Ok(Json(session))
}

pub(crate) async fn handle_patch_session(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
    Json(patch): Json<PatchSessionSpecRequest>,
) -> Result<Json<Session>, ApiError> {
    let principal = state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "PATCH",
            &format!("/api/v1/sessions/{session_id}"),
            &headers,
        )
        .await?;
    require_non_agent_principal(&principal)?;
    let id = SessionId::new(session_id);
    let session = state.store.patch_session(&id, patch)?;
    Ok(Json(session))
}

fn read_session_context(
    state: &ApiServerState,
    session_id: String,
    query: ContextQuery,
) -> Result<Json<SessionContextResponse>, ApiError> {
    let id = SessionId::new(session_id);
    let _existing = state
        .store
        .get_session(&id)?
        .ok_or_else(|| StoreError::NotFound(format!("session {id}")))?;
    let ctx = state.store.read_effective_context_with_options(
        &id,
        query.mode,
        query.include_batches.unwrap_or(true),
    )?;
    Ok(Json(ctx))
}

pub(crate) async fn handle_get_session_context(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
    Query(query): Query<ContextQuery>,
) -> Result<Json<SessionContextResponse>, ApiError> {
    state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "GET",
            &format!("/api/v1/sessions/{session_id}/context"),
            &headers,
        )
        .await?;
    read_session_context(&state, session_id, query)
}

pub(crate) async fn handle_get_daemon_session_context(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
    Query(query): Query<ContextQuery>,
) -> Result<Json<SessionContextResponse>, ApiError> {
    state
        .extensions
        .authenticate(
            AuthScope::DaemonTunnel,
            "GET",
            &format!("/api/v1/daemon/sessions/{session_id}/context"),
            &headers,
        )
        .await?;
    read_session_context(&state, session_id, query)
}

pub(crate) async fn handle_query_workspace_session_history(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
    Json(req): Json<SessionHistoryQueryRequest>,
) -> Result<Json<SessionHistoryQueryResponse>, ApiError> {
    state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "POST",
            &format!("/api/v1/sessions/{session_id}/workspace-history"),
            &headers,
        )
        .await?;
    let id = SessionId::new(session_id);
    let resp = state.store.query_workspace_session_history(&id, req)?;
    Ok(Json(resp))
}

pub(crate) async fn handle_list_session_activations(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
) -> Result<Json<Vec<Activation>>, ApiError> {
    state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "GET",
            &format!("/api/v1/sessions/{session_id}/activations"),
            &headers,
        )
        .await?;
    let id = SessionId::new(session_id);
    let _existing = state
        .store
        .get_session(&id)?
        .ok_or_else(|| StoreError::NotFound(format!("session {id}")))?;
    let activations = state.store.list_session_activations(&id)?;
    Ok(Json(activations))
}

pub(crate) async fn handle_enqueue_session_message(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Path((session_id, queue_kind_str)): Path<(String, String)>,
    Json(req): Json<EnqueueSessionMessageRequest>,
) -> Result<(StatusCode, Json<EnqueueSessionMessageResponse>), ApiError> {
    let principal = state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "POST",
            &format!("/api/v1/sessions/{session_id}/queues/{queue_kind_str}"),
            &headers,
        )
        .await?;
    require_non_agent_principal(&principal)?;
    let queue_kind = QueueKind::parse(&queue_kind_str).ok_or_else(|| {
        (
            StatusCode::BAD_REQUEST,
            format!("invalid queue kind '{queue_kind_str}' (expected 'realtime' or 'pending')"),
        )
    })?;
    let id = SessionId::new(session_id);
    let (resp, _) = state.store.enqueue_session_message(&id, queue_kind, req)?;
    Ok((StatusCode::CREATED, Json(resp)))
}

pub(crate) async fn handle_list_session_queues(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
) -> Result<Json<SessionQueuesResponse>, ApiError> {
    state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "GET",
            &format!("/api/v1/sessions/{session_id}/queues"),
            &headers,
        )
        .await?;
    let id = SessionId::new(session_id);
    let resp = state.store.list_session_queues(&id)?;
    Ok(Json(resp))
}

pub(crate) async fn handle_withdraw_session_queue_message(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Path((session_id, target)): Path<(String, String)>,
) -> Result<Json<WithdrawSessionQueueMessageResponse>, ApiError> {
    let principal = state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "DELETE",
            &format!("/api/v1/sessions/{session_id}/queues/{target}"),
            &headers,
        )
        .await?;
    require_non_agent_principal(&principal)?;
    let message_id: i64 = target.parse().map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            format!("invalid queue message id '{target}'"),
        )
    })?;
    let id = SessionId::new(session_id);
    let resp = state
        .store
        .withdraw_session_queue_message(&id, message_id)?;
    Ok(Json(resp))
}

pub(crate) async fn handle_resume_session(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
) -> Result<(StatusCode, Json<ResumeSessionResponse>), ApiError> {
    let principal = state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "POST",
            &format!("/api/v1/sessions/{session_id}/resume"),
            &headers,
        )
        .await?;
    require_non_agent_principal(&principal)?;
    let id = SessionId::new(session_id);
    let (resp, _) = state.store.resume_session(&id)?;
    Ok((StatusCode::CREATED, Json(resp)))
}

pub(crate) async fn handle_get_activation(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Path(activation_id): Path<String>,
) -> Result<Json<Activation>, ApiError> {
    state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "GET",
            &format!("/api/v1/activations/{activation_id}"),
            &headers,
        )
        .await?;
    let id = ActivationId::new(activation_id);
    let act = state
        .store
        .get_activation(&id)?
        .ok_or_else(|| StoreError::NotFound(format!("activation {id}")))?;
    Ok(Json(act))
}

pub(crate) async fn handle_patch_activation(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Path(activation_id): Path<String>,
    Json(patch): Json<PatchActivationSpecRequest>,
) -> Result<Json<Activation>, ApiError> {
    let principal = state
        .extensions
        .authenticate(
            AuthScope::ClientHttp,
            "PATCH",
            &format!("/api/v1/activations/{activation_id}"),
            &headers,
        )
        .await?;
    require_non_agent_principal(&principal)?;
    let id = ActivationId::new(activation_id);
    let outcome = state.store.patch_activation(&id, patch)?;
    Ok(Json(outcome.activation))
}

pub(crate) async fn handle_read_events(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Query(query): Query<WatchQuery>,
) -> Result<Json<Vec<SessionEventEnvelope>>, ApiError> {
    state
        .extensions
        .authenticate(AuthScope::ClientHttp, "GET", "/api/v1/events", &headers)
        .await?;
    let events = state.store.read_events_after_with_mode(
        query.session_id.as_ref(),
        query.after_rv.unwrap_or(0),
        query.mode,
    )?;
    Ok(Json(events))
}

pub(crate) async fn handle_watch_events(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Query(query): Query<WatchQuery>,
) -> Result<Sse<impl Stream<Item = Result<SseEvent, Infallible>>>, ApiError> {
    state
        .extensions
        .authenticate(AuthScope::ClientHttp, "GET", "/api/v1/watch", &headers)
        .await?;
    let live_rx = state.store.subscribe_events();
    let after_rv = query.after_rv.unwrap_or(0);
    let filter_session = query.session_id.clone();
    let mode = query.mode;

    let historical =
        state
            .store
            .read_events_after_with_mode(filter_session.as_ref(), after_rv, mode)?;

    let stream = async_stream_events(historical, live_rx, filter_session, after_rv, mode);
    Ok(Sse::new(stream).keep_alive(KeepAlive::default()))
}

fn async_stream_events(
    historical: Vec<SessionEventEnvelope>,
    mut live_rx: tokio::sync::broadcast::Receiver<SessionEventEnvelope>,
    filter_session: Option<SessionId>,
    after_rv: u64,
    mode: ContentFetchMode,
) -> impl Stream<Item = Result<SseEvent, Infallible>> {
    let (tx, rx) = mpsc::unbounded_channel::<Result<SseEvent, Infallible>>();

    tokio::spawn(async move {
        let mut highest_rv = after_rv;
        for ev in historical {
            let rv = ev.resource_version.value();
            if rv > highest_rv {
                highest_rv = rv;
            }
            if let Ok(json_str) = serde_json::to_string(&ev) {
                let sse = SseEvent::default()
                    .id(rv.to_string())
                    .event(ev.event.kind_name())
                    .data(json_str);
                if tx.send(Ok(sse)).is_err() {
                    return;
                }
            }
        }

        while let Ok(mut ev) = live_rx.recv().await {
            let is_ephemeral = ev.event.is_ephemeral_stream_delta();
            let rv = ev.resource_version.value();
            if !is_ephemeral && rv <= highest_rv {
                continue;
            }
            if let Some(ref target_sess) = filter_session {
                if &ev.session_id != target_sess {
                    continue;
                }
            }
            if !is_ephemeral {
                highest_rv = rv;
            }
            if mode == ContentFetchMode::View {
                ev.apply_view_mode();
            }
            if let Ok(json_str) = serde_json::to_string(&ev) {
                let sse = SseEvent::default()
                    .id(rv.to_string())
                    .event(ev.event.kind_name())
                    .data(json_str);
                if tx.send(Ok(sse)).is_err() {
                    return;
                }
            }
        }
    });

    futures::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    })
}
