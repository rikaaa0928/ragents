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

use super::require_non_agent_principal;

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
