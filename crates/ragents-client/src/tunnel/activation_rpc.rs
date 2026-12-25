use super::{AckPayload, DaemonTunnelHandle};
use crate::ClientError;
use openresponses_rust::Item;
use ragents_protocol::*;
use uuid::Uuid;

impl DaemonTunnelHandle {
    pub async fn accept_activation(
        &self,
        session_id: SessionId,
        activation_id: ActivationId,
        lease_epoch: LeaseEpoch,
        effective_config: ConfigRevision,
        effective_permission: PermissionSnapshot,
    ) -> Result<ResourceVersion, ClientError> {
        let request_id = format!("req_{}", Uuid::now_v7());
        let resp = self
            .call(DaemonToServerMessage::AcceptActivation {
                request_id,
                session_id,
                activation_id,
                lease_epoch,
                effective_config: Box::new(effective_config),
                effective_permission: Box::new(effective_permission),
            })
            .await?;
        Self::expect_ack(resp).map(|(rv, _, _, _)| rv.unwrap_or_default())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn commit_batch(
        &self,
        session_id: SessionId,
        activation_id: ActivationId,
        lease_epoch: LeaseEpoch,
        kind: ItemBatchKind,
        turn_id: Option<TurnId>,
        response_id: Option<String>,
        items: Vec<Item>,
        companion_event: BatchCompanionEvent,
    ) -> Result<BatchSeq, ClientError> {
        self.commit_batch_with_drain(
            session_id,
            activation_id,
            lease_epoch,
            kind,
            turn_id,
            response_id,
            items,
            companion_event,
            false,
        )
        .await
        .map(|(seq, _)| seq)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn commit_batch_with_drain(
        &self,
        session_id: SessionId,
        activation_id: ActivationId,
        lease_epoch: LeaseEpoch,
        kind: ItemBatchKind,
        turn_id: Option<TurnId>,
        response_id: Option<String>,
        items: Vec<Item>,
        companion_event: BatchCompanionEvent,
        drain_realtime: bool,
    ) -> Result<(BatchSeq, DrainedRealtimeBatch), ClientError> {
        let request_id = format!("req_{}", Uuid::now_v7());
        let resp = self
            .call(DaemonToServerMessage::CommitBatch {
                request_id,
                session_id,
                activation_id,
                lease_epoch,
                kind,
                turn_id,
                response_id,
                items,
                companion_event,
                drain_realtime,
            })
            .await?;
        Self::expect_ack(resp)
            .map(|(_, batch_seq, _, drained)| (batch_seq.unwrap_or_default(), drained))
    }

    pub async fn begin_turn(
        &self,
        session_id: SessionId,
        activation_id: ActivationId,
        lease_epoch: LeaseEpoch,
        turn_id: TurnId,
        include_context: bool,
    ) -> Result<
        (
            DrainedRealtimeBatch,
            Option<Vec<Item>>,
            Option<SessionUsageAnchor>,
        ),
        ClientError,
    > {
        let request_id = format!("req_{}", Uuid::now_v7());
        let resp = self
            .call(DaemonToServerMessage::BeginTurn {
                request_id,
                session_id,
                activation_id,
                lease_epoch,
                turn_id,
                include_context,
            })
            .await?;
        match resp {
            ServerToDaemonMessage::BeginTurnReply {
                ok: true,
                drained_realtime,
                effective_items,
                latest_usage,
                ..
            } => Ok((drained_realtime, effective_items, latest_usage)),
            ServerToDaemonMessage::BeginTurnReply {
                ok: false, error, ..
            } => Err(ClientError::Tunnel(
                error.unwrap_or_else(|| "begin turn failed".into()),
            )),
            other => Err(ClientError::Tunnel(format!(
                "unexpected begin turn reply: {other:?}"
            ))),
        }
    }

    pub async fn emit_event(
        &self,
        session_id: SessionId,
        activation_id: ActivationId,
        lease_epoch: LeaseEpoch,
        turn_id: Option<TurnId>,
        event: SessionEvent,
    ) -> Result<ResourceVersion, ClientError> {
        if event.is_ephemeral_stream_delta() {
            let out_tx = {
                let guard = self.inner.lock().expect("tunnel mutex poisoned");
                guard.out_tx.clone()
            };
            let _ = out_tx.send(DaemonToServerMessage::EmitEvent {
                request_id: String::new(),
                session_id,
                activation_id,
                lease_epoch,
                turn_id,
                event,
            });
            return Ok(ResourceVersion::new(0));
        }

        let request_id = format!("req_{}", Uuid::now_v7());
        let resp = self
            .call(DaemonToServerMessage::EmitEvent {
                request_id,
                session_id,
                activation_id,
                lease_epoch,
                turn_id,
                event,
            })
            .await?;
        Self::expect_ack(resp).map(|(rv, _, _, _)| rv.unwrap_or_default())
    }

    pub async fn push_realtime_message(
        &self,
        session_id: SessionId,
        activation_id: Option<ActivationId>,
        content: Vec<openresponses_rust::MessageContent>,
    ) -> Result<(), ClientError> {
        let request_id = format!("req_{}", Uuid::now_v7());
        let resp = self
            .call(DaemonToServerMessage::PushRealtimeMessage {
                request_id,
                session_id,
                activation_id,
                content,
            })
            .await?;
        Self::expect_ack(resp).map(|_| ())
    }

    pub async fn drain_realtime_messages(
        &self,
        session_id: SessionId,
        activation_id: ActivationId,
        lease_epoch: LeaseEpoch,
        turn_id: Option<TurnId>,
    ) -> Result<DrainedRealtimeBatch, ClientError> {
        let request_id = format!("req_{}", Uuid::now_v7());
        let resp = self
            .call(DaemonToServerMessage::DrainRealtimeMessages {
                request_id,
                session_id,
                activation_id,
                lease_epoch,
                turn_id,
            })
            .await?;
        match resp {
            ServerToDaemonMessage::RealtimeMessagesReply {
                ok: true, drained, ..
            } => Ok(drained),
            ServerToDaemonMessage::RealtimeMessagesReply {
                ok: false, error, ..
            } => Err(ClientError::Tunnel(
                error.unwrap_or_else(|| "drain realtime messages failed".into()),
            )),
            other => Err(ClientError::Tunnel(format!(
                "unexpected realtime messages reply: {other:?}"
            ))),
        }
    }

    pub async fn complete_activation(
        &self,
        session_id: SessionId,
        activation_id: ActivationId,
        lease_epoch: LeaseEpoch,
        turn_id: Option<TurnId>,
        outcome: ActivationTerminalOutcome,
    ) -> Result<ResourceVersion, ClientError> {
        let request_id = format!("req_{}", Uuid::now_v7());
        let resp = self
            .call(DaemonToServerMessage::CompleteActivation {
                request_id,
                session_id,
                activation_id,
                lease_epoch,
                turn_id,
                outcome,
            })
            .await?;
        Self::expect_ack(resp).map(|(rv, _, _, _)| rv.unwrap_or_default())
    }

    pub async fn rollover_compacted_session(
        &self,
        request: RolloverCompactedSessionRequest,
    ) -> Result<RolloverCompactedSessionResponse, ClientError> {
        let request_id = format!("req_{}", Uuid::now_v7());
        let resp = self
            .call(DaemonToServerMessage::RolloverCompactedSession {
                request_id,
                request: Box::new(request),
            })
            .await?;
        match resp {
            ServerToDaemonMessage::RolloverCompactedSessionReply {
                ok: true,
                response: Some(response),
                ..
            } => Ok(*response),
            ServerToDaemonMessage::RolloverCompactedSessionReply {
                ok: false, error, ..
            } => {
                Err(ClientError::Tunnel(error.unwrap_or_else(|| {
                    "rollover compacted session failed".into()
                })))
            }
            other => Err(ClientError::Tunnel(format!(
                "unexpected rollover compacted session reply: {other:?}"
            ))),
        }
    }

    pub async fn query_session_history(
        &self,
        session_id: SessionId,
        request: SessionHistoryQueryRequest,
    ) -> Result<SessionHistoryQueryResponse, ClientError> {
        let request_id = format!("req_{}", Uuid::now_v7());
        let resp = self
            .call(DaemonToServerMessage::QuerySessionHistory {
                request_id,
                session_id,
                request: Box::new(request),
            })
            .await?;
        match resp {
            ServerToDaemonMessage::QuerySessionHistoryReply { response, .. } => Ok(*response),
            other => Err(ClientError::Tunnel(format!(
                "unexpected query session history reply: {other:?}"
            ))),
        }
    }

    pub fn send_node_extension_reply(
        &self,
        request_id: String,
        response: NodeExtensionCallResponse,
    ) {
        let out_tx = {
            let guard = self.inner.lock().expect("tunnel mutex poisoned");
            guard.out_tx.clone()
        };
        let _ = out_tx.send(DaemonToServerMessage::NodeExtensionReply {
            request_id,
            response: Box::new(response),
        });
    }

    pub fn report_session_process_exited(
        &self,
        session_id: SessionId,
        process: ManagedProcessInfo,
    ) {
        let out_tx = {
            let guard = self.inner.lock().expect("tunnel mutex poisoned");
            guard.out_tx.clone()
        };
        let _ = out_tx.send(DaemonToServerMessage::ReportSessionProcessExited {
            session_id,
            process,
        });
    }

    pub fn send_list_session_processes_reply(
        &self,
        request_id: String,
        response: ListSessionProcessesResponse,
    ) {
        let out_tx = {
            let guard = self.inner.lock().expect("tunnel mutex poisoned");
            guard.out_tx.clone()
        };
        let _ = out_tx.send(DaemonToServerMessage::ListSessionProcessesReply {
            request_id,
            response: Box::new(response),
        });
    }

    pub fn send_stop_session_process_reply(
        &self,
        request_id: String,
        response: StopSessionProcessResponse,
    ) {
        let out_tx = {
            let guard = self.inner.lock().expect("tunnel mutex poisoned");
            guard.out_tx.clone()
        };
        let _ = out_tx.send(DaemonToServerMessage::StopSessionProcessReply {
            request_id,
            response: Box::new(response),
        });
    }

    pub(super) fn expect_ack(msg: ServerToDaemonMessage) -> Result<AckPayload, ClientError> {
        match msg {
            ServerToDaemonMessage::Ack {
                ok: true,
                resource_version,
                batch_seq,
                spawned_session_id,
                drained_realtime,
                ..
            } => Ok((
                resource_version,
                batch_seq,
                spawned_session_id,
                drained_realtime,
            )),
            ServerToDaemonMessage::Ack {
                ok: false, error, ..
            } => {
                Err(ClientError::Tunnel(error.unwrap_or_else(|| {
                    "daemon tunnel operation rejected".into()
                })))
            }
            other => Err(ClientError::Tunnel(format!(
                "expected Ack message, got {other:?}"
            ))),
        }
    }

    pub(super) fn extract_request_id(msg: &DaemonToServerMessage) -> &str {
        match msg {
            DaemonToServerMessage::RegisterNode { request_id, .. }
            | DaemonToServerMessage::ResolveModelProvider { request_id, .. }
            | DaemonToServerMessage::Heartbeat { request_id, .. }
            | DaemonToServerMessage::AcceptActivation { request_id, .. }
            | DaemonToServerMessage::CommitBatch { request_id, .. }
            | DaemonToServerMessage::BeginTurn { request_id, .. }
            | DaemonToServerMessage::EmitEvent { request_id, .. }
            | DaemonToServerMessage::PushRealtimeMessage { request_id, .. }
            | DaemonToServerMessage::DrainRealtimeMessages { request_id, .. }
            | DaemonToServerMessage::CompleteActivation { request_id, .. }
            | DaemonToServerMessage::RolloverCompactedSession { request_id, .. }
            | DaemonToServerMessage::QuerySessionHistory { request_id, .. }
            | DaemonToServerMessage::NodeExtensionReply { request_id, .. }
            | DaemonToServerMessage::ListSessionProcessesReply { request_id, .. }
            | DaemonToServerMessage::StopSessionProcessReply { request_id, .. } => request_id,
            DaemonToServerMessage::ReportSessionProcessExited { .. } => "",
        }
    }
}
