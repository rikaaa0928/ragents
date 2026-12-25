mod extensions;
mod sessions;

pub(crate) use extensions::*;
pub(crate) use sessions::*;

use super::{ApiError, ApiServerState};
use crate::store::StoreError;
use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    Json,
};
use ragents_protocol::*;

pub(crate) async fn handle_get_cluster(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
) -> Result<Json<Cluster>, ApiError> {
    state
        .extensions
        .authenticate(AuthScope::ClientHttp, "GET", "/api/v1/cluster", &headers)
        .await?;
    Ok(Json(state.store.get_cluster()?))
}

pub(crate) async fn handle_patch_cluster(
    State(state): State<ApiServerState>,
    headers: HeaderMap,
    Json(patch): Json<PatchClusterRequest>,
) -> Result<Json<Cluster>, ApiError> {
    let principal = state
        .extensions
        .authenticate(AuthScope::ClientHttp, "PATCH", "/api/v1/cluster", &headers)
        .await?;
    require_non_agent_principal(&principal)?;

    let (mut cluster, effects) = state.store.patch_cluster(patch)?;
    let mut updated_nodes = effects.updated_nodes;

    if effects.auto_discover_changed {
        if cluster.status.effective_auto_discover_models {
            if let Ok((_, refreshed_nodes)) = state
                .model_catalog
                .refresh_with_updated_nodes(Some(&state.store))
                .await
            {
                for n in refreshed_nodes {
                    if !updated_nodes.iter().any(|u| u.metadata.id == n.metadata.id) {
                        updated_nodes.push(n);
                    }
                }
                cluster = state.store.get_cluster()?;
            }
        } else {
            state.model_catalog.clear_discovered_cache();
            state.store.clear_cluster_discovered();
        }
    }

    for node in updated_nodes {
        state.push_node_config(node);
    }
    if effects.ext_changed {
        state.broadcast_extension_sync();
    }
    Ok(Json(cluster))
}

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
    let (catalog, updated_nodes) = state
        .model_catalog
        .refresh_with_updated_nodes(Some(&state.store))
        .await
        .map_err(|e| (StatusCode::BAD_GATEWAY, e.to_string()))?;
    for node in updated_nodes {
        state.push_node_config(node);
    }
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
    Json(patch): Json<PatchNodeRequest>,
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
    let ext_changed = patch.mut_spec.as_ref().is_some_and(|ms| {
        ms.extra_extensions.is_some()
            || ms.extension_overrides.is_some()
            || ms.extra_interceptors.is_some()
            || ms.interceptor_overrides.is_some()
            || ms.local_dev_extensions.is_some()
    });
    let id = NodeId::new(node_id);
    let updated = state.store.patch_node(&id, patch)?;
    state.push_node_config(updated.clone());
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
