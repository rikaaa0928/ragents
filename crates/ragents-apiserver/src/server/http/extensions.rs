use super::{ApiError, ApiServerState};
use crate::store::StoreError;
use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    Json,
};
use ragents_protocol::*;

use super::require_non_agent_principal;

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
