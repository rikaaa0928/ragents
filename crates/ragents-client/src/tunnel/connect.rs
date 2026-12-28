use super::{ActiveConnection, DaemonPushEvent, DaemonTunnelHandle};
use crate::ClientError;
use futures::{SinkExt, StreamExt};
use ragents_protocol::*;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{mpsc, oneshot, Notify};
use tokio_tungstenite::{
    client_async_tls_with_config, client_async_with_config, tungstenite::Message as WsMessage,
    WebSocketStream,
};
use tokio_util::sync::CancellationToken;

pub async fn connect_daemon_tunnel(
    ws_url: &str,
) -> Result<(DaemonTunnelHandle, mpsc::UnboundedReceiver<DaemonPushEvent>), ClientError> {
    connect_daemon_tunnel_with_token(ws_url, None).await
}

const MAX_DAEMON_TUNNEL_WS_BYTES: usize = 1024 * 1024 * 1024;

fn daemon_tunnel_ws_config() -> tokio_tungstenite::tungstenite::protocol::WebSocketConfig {
    tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default()
        .max_message_size(Some(MAX_DAEMON_TUNNEL_WS_BYTES))
        .max_frame_size(Some(MAX_DAEMON_TUNNEL_WS_BYTES))
}

pub async fn connect_daemon_tunnel_with_token(
    ws_url: &str,
    auth_token: Option<&str>,
) -> Result<(DaemonTunnelHandle, mpsc::UnboundedReceiver<DaemonPushEvent>), ClientError> {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

    if let Some(unix_spec) = ws_url.strip_prefix("ws+unix://") {
        #[cfg(unix)]
        {
            let (sock_path, ws_path) = match unix_spec.split_once('|') {
                Some((sock, p)) if !p.is_empty() => (sock, p),
                Some((sock, _)) => (sock, "/api/v1/daemon/tunnel"),
                None => (unix_spec, "/api/v1/daemon/tunnel"),
            };
            let normalized_path = if ws_path.starts_with('/') {
                ws_path.to_string()
            } else {
                format!("/{ws_path}")
            };
            let mut req = format!("ws://localhost{normalized_path}")
                .into_client_request()
                .map_err(|e| ClientError::WebSocket(Box::new(e)))?;
            if let Some(tok) = auth_token {
                if let Ok(val) = format!("Bearer {tok}").parse() {
                    req.headers_mut().insert("Authorization", val);
                }
            }
            let unix_stream = tokio::net::UnixStream::connect(sock_path)
                .await
                .map_err(|e| ClientError::Tunnel(format!("websocket uds connect failed: {e}")))?;
            let (ws_stream, _) =
                client_async_with_config(req, unix_stream, Some(daemon_tunnel_ws_config()))
                    .await
                    .map_err(|e| ClientError::WebSocket(Box::new(e)))?;
            return Ok(spawn_tunnel_stream(ws_stream));
        }
        #[cfg(not(unix))]
        {
            let _ = unix_spec;
            return Err(ClientError::Tunnel(
                "ws+unix:// daemon tunnel is only supported on Unix platforms".into(),
            ));
        }
    }

    let mut req = ws_url
        .into_client_request()
        .map_err(|e| ClientError::WebSocket(Box::new(e)))?;
    if let Some(tok) = auth_token {
        if let Ok(val) = format!("Bearer {tok}").parse() {
            req.headers_mut().insert("Authorization", val);
        }
    }
    let uri = req.uri().clone();
    let raw_host = uri
        .host()
        .ok_or_else(|| ClientError::Tunnel("websocket url missing host".into()))?;
    let host = raw_host.trim_start_matches('[').trim_end_matches(']');
    let port = uri
        .port_u16()
        .or_else(|| match uri.scheme_str() {
            Some("wss") => Some(443),
            Some("ws") => Some(80),
            _ => None,
        })
        .ok_or_else(|| ClientError::Tunnel("unsupported websocket url scheme".into()))?;
    let tcp_stream = tokio::net::TcpStream::connect((host, port))
        .await
        .map_err(|e| ClientError::Tunnel(format!("websocket tcp connect failed: {e}")))?;
    let _ = tcp_stream.set_nodelay(true);
    let keepalive = socket2::TcpKeepalive::new()
        .with_time(std::time::Duration::from_secs(15))
        .with_interval(std::time::Duration::from_secs(5));
    let _ = socket2::SockRef::from(&tcp_stream).set_tcp_keepalive(&keepalive);

    crate::ensure_rustls_crypto_provider();
    let (ws_stream, _) =
        client_async_tls_with_config(req, tcp_stream, Some(daemon_tunnel_ws_config()), None)
            .await
            .map_err(|e| ClientError::WebSocket(Box::new(e)))?;
    Ok(spawn_tunnel_stream(ws_stream))
}

fn spawn_tunnel_stream<S>(
    ws_stream: WebSocketStream<S>,
) -> (DaemonTunnelHandle, mpsc::UnboundedReceiver<DaemonPushEvent>)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut ws_sink, mut ws_source) = ws_stream.split();

    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<DaemonToServerMessage>();
    let (push_tx, push_rx) = mpsc::unbounded_channel::<DaemonPushEvent>();
    let pending: Arc<Mutex<HashMap<String, oneshot::Sender<ServerToDaemonMessage>>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let disconnected = Arc::new(AtomicBool::new(false));
    let cancel = CancellationToken::new();

    let writer_cancel = cancel.clone();
    let writer_disc = disconnected.clone();
    let writer_pending = pending.clone();
    let writer_push_tx = push_tx.clone();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                _ = writer_cancel.cancelled() => {
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_secs(2),
                        ws_sink.close(),
                    )
                    .await;
                    break;
                }
                maybe_msg = out_rx.recv() => {
                    let Some(msg) = maybe_msg else {
                        let _ = tokio::time::timeout(
                            std::time::Duration::from_secs(2),
                            ws_sink.close(),
                        )
                        .await;
                        break;
                    };
                    if let Ok(text) = serde_json::to_string(&msg) {
                        if let Err(err) = ws_sink.send(WsMessage::Text(text.into())).await {
                            eprintln!("[ragents-client] daemon tunnel write error: {err}");
                            break;
                        }
                    }
                }
            }
        }
        writer_disc.store(true, Ordering::Release);
        writer_pending
            .lock()
            .expect("pending mutex poisoned")
            .clear();
        let _ = writer_push_tx.send(DaemonPushEvent::Disconnected);
    });

    let push_tx_for_handle = push_tx.clone();
    let pending_reader = pending.clone();
    let reader_cancel = cancel.clone();
    let reader_disc = disconnected.clone();
    tokio::spawn(async move {
        loop {
            let frame = tokio::select! {
                biased;
                _ = reader_cancel.cancelled() => break,
                next_frame = ws_source.next() => match next_frame {
                    Some(Ok(frame)) => frame,
                    Some(Err(err)) => {
                        eprintln!("[ragents-client] daemon tunnel read error: {err}");
                        break;
                    }
                    None => break,
                }
            };
            let text = match frame {
                WsMessage::Text(t) => t.to_string(),
                WsMessage::Binary(b) => match String::from_utf8(b.to_vec()) {
                    Ok(s) => s,
                    Err(_) => continue,
                },
                WsMessage::Close(_) => break,
                _ => continue,
            };

            let incoming: ServerToDaemonMessage = match serde_json::from_str(&text) {
                Ok(m) => m,
                Err(_) => continue,
            };

            match incoming {
                ServerToDaemonMessage::Registered { ref request_id, .. }
                | ServerToDaemonMessage::ModelProviderReply { ref request_id, .. }
                | ServerToDaemonMessage::Ack { ref request_id, .. }
                | ServerToDaemonMessage::BeginTurnReply { ref request_id, .. }
                | ServerToDaemonMessage::RealtimeMessagesReply { ref request_id, .. }
                | ServerToDaemonMessage::RolloverCompactedSessionReply { ref request_id, .. }
                | ServerToDaemonMessage::QuerySessionHistoryReply { ref request_id, .. } => {
                    let req_id = request_id.clone();
                    let tx = pending_reader
                        .lock()
                        .expect("pending mutex poisoned")
                        .remove(&req_id);
                    if let Some(tx) = tx {
                        let _ = tx.send(incoming);
                    }
                }
                ServerToDaemonMessage::DispatchActivation {
                    session,
                    activation,
                    lease_epoch,
                    cluster_system_prompt,
                    node,
                    cluster_default_model,
                    cluster_model_provider,
                    effective_extensions,
                } => {
                    let _ = push_tx.send(DaemonPushEvent::DispatchActivation {
                        session,
                        activation,
                        lease_epoch,
                        cluster_system_prompt,
                        node,
                        cluster_default_model,
                        cluster_model_provider,
                        effective_extensions,
                    });
                }
                ServerToDaemonMessage::SyncClusterExtensions {
                    revision,
                    artifacts,
                    effective_interceptors,
                } => {
                    let _ = push_tx.send(DaemonPushEvent::SyncClusterExtensions {
                        revision,
                        artifacts,
                        effective_interceptors,
                    });
                }
                ServerToDaemonMessage::SyncNodeConfig { node } => {
                    let _ = push_tx.send(DaemonPushEvent::SyncNodeConfig { node });
                }
                ServerToDaemonMessage::ReconcileActivation {
                    session_id,
                    activation_id,
                    lease_epoch,
                    desired_phase,
                    interaction_responses,
                } => {
                    let _ = push_tx.send(DaemonPushEvent::ReconcileActivation {
                        session_id,
                        activation_id,
                        lease_epoch,
                        desired_phase,
                        interaction_responses,
                    });
                }
                ServerToDaemonMessage::CleanupSession { session_id } => {
                    let _ = push_tx.send(DaemonPushEvent::CleanupSession { session_id });
                }
                ServerToDaemonMessage::NodeExtensionCall {
                    request_id,
                    request,
                } => {
                    let _ = push_tx.send(DaemonPushEvent::NodeExtensionCall {
                        request_id,
                        request,
                    });
                }
                ServerToDaemonMessage::ListSessionProcesses {
                    request_id,
                    session_id,
                } => {
                    let _ = push_tx.send(DaemonPushEvent::ListSessionProcesses {
                        request_id,
                        session_id,
                    });
                }
                ServerToDaemonMessage::StopSessionProcess {
                    request_id,
                    session_id,
                    process_id,
                } => {
                    let _ = push_tx.send(DaemonPushEvent::StopSessionProcess {
                        request_id,
                        session_id,
                        process_id,
                    });
                }
                ServerToDaemonMessage::EventNotification { .. } => {}
            }
        }
        reader_disc.store(true, Ordering::Release);
        pending_reader
            .lock()
            .expect("pending mutex poisoned")
            .clear();
        let _ = push_tx.send(DaemonPushEvent::Disconnected);
    });

    (
        DaemonTunnelHandle {
            inner: Arc::new(Mutex::new(ActiveConnection {
                epoch: 0,
                out_tx,
                pending,
                push_tx: push_tx_for_handle,
                disconnected,
                cancel,
            })),
            auto_reconnect: Arc::new(AtomicBool::new(false)),
            state_notify: Arc::new(Notify::new()),
        },
        push_rx,
    )
}
