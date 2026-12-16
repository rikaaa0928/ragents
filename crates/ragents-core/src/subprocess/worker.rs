use super::protocol::{
    connect_ipc_stream, send_jsonl, BoxedReader, BoxedWriter, ParentToWorkerMessage,
    WorkerToParentMessage,
};
use crate::error::CoreError;
use crate::host::{
    BeginTurnOutput, CommitModelOutputResult, CoreExecutor, CoreHost, ModelEndpointConfig,
    PermissionOutcome,
};
use crate::model::ModelBackend;
use crate::runner::InProcessExecutor;
use async_trait::async_trait;
use openresponses_rust::{CreateResponseBody, Item, ResponseResource, Usage};
use ragents_protocol::*;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

pub async fn run_subprocess_worker(ipc_addr: &str, ipc_token: &str) -> Result<(), CoreError> {
    crate::ensure_rustls_crypto_provider();
    let (reader, mut writer) = connect_ipc_stream(ipc_addr).await?;
    let mut lines = BufReader::new(reader).lines();

    send_jsonl(
        &mut writer,
        &WorkerToParentMessage::Hello {
            ipc_token: ipc_token.to_string(),
        },
    )
    .await?;

    let start_line = lines
        .next_line()
        .await
        .map_err(|e| CoreError::HostError(format!("worker read Start error: {e}")))?
        .ok_or_else(|| CoreError::HostError("parent closed ipc before Start".into()))?;

    let start_msg: ParentToWorkerMessage = serde_json::from_str(&start_line)?;
    let run_spec = match start_msg {
        ParentToWorkerMessage::Start { run_spec } => *run_spec,
        other => {
            return Err(CoreError::HostError(format!(
                "expected Start message, got {other:?}"
            )))
        }
    };

    let _ = std::env::set_current_dir(&run_spec.workspace_root);

    let channel = Arc::new(Mutex::new(WorkerIpcChannel { lines, writer }));
    let host_proxy: Arc<dyn CoreHost> = Arc::new(IpcCoreHostProxy {
        channel: channel.clone(),
    });
    let model_proxy: Arc<dyn ModelBackend> = Arc::new(IpcModelBackendProxy {
        channel: channel.clone(),
    });

    let in_proc = InProcessExecutor;
    let exec_res = in_proc
        .execute(run_spec, host_proxy, model_proxy, CancellationToken::new())
        .await;

    let finished_msg = WorkerToParentMessage::Finished {
        result: exec_res.map_err(|e| e.to_string()),
    };
    let mut guard = channel.lock().await;
    send_jsonl(&mut guard.writer, &finished_msg).await?;
    let _ = guard.writer.flush().await;
    Ok(())
}

struct WorkerIpcChannel {
    lines: Lines<BufReader<BoxedReader>>,
    writer: BoxedWriter,
}

impl WorkerIpcChannel {
    async fn call(
        &mut self,
        req: &WorkerToParentMessage,
    ) -> Result<ParentToWorkerMessage, CoreError> {
        send_jsonl(&mut self.writer, req).await?;
        let line = self
            .lines
            .next_line()
            .await
            .map_err(|e| CoreError::HostError(format!("worker ipc read error: {e}")))?
            .ok_or_else(|| CoreError::Cancelled)?;
        Ok(serde_json::from_str(&line)?)
    }
}

struct IpcCoreHostProxy {
    channel: Arc<Mutex<WorkerIpcChannel>>,
}

#[async_trait]
impl CoreHost for IpcCoreHostProxy {
    async fn report_prepared_config(
        &self,
        extension_prompts: std::collections::BTreeMap<String, String>,
        effective_tools: Vec<String>,
    ) -> Result<(), CoreError> {
        let mut ch = self.channel.lock().await;
        match ch
            .call(&WorkerToParentMessage::ReportPreparedConfig {
                extension_prompts,
                effective_tools,
            })
            .await?
        {
            ParentToWorkerMessage::ReportPreparedConfigReply { result } => {
                result.map_err(CoreError::HostError)
            }
            other => Err(CoreError::HostError(format!(
                "unexpected reply to ReportPreparedConfig: {other:?}"
            ))),
        }
    }

    async fn load_effective_context(&self) -> Result<Vec<Item>, CoreError> {
        let mut ch = self.channel.lock().await;
        match ch
            .call(&WorkerToParentMessage::LoadEffectiveContext)
            .await?
        {
            ParentToWorkerMessage::EffectiveContextReply { result } => {
                result.map_err(CoreError::HostError)
            }
            other => Err(CoreError::HostError(format!(
                "unexpected reply to LoadEffectiveContext: {other:?}"
            ))),
        }
    }

    async fn begin_turn(
        &self,
        turn_id: &TurnId,
        include_context: bool,
    ) -> Result<BeginTurnOutput, CoreError> {
        let mut ch = self.channel.lock().await;
        match ch
            .call(&WorkerToParentMessage::BeginTurn {
                turn_id: turn_id.clone(),
                include_context,
            })
            .await?
        {
            ParentToWorkerMessage::BeginTurnReply { result } => {
                result.map_err(CoreError::HostError)
            }
            other => Err(CoreError::HostError(format!(
                "unexpected reply to BeginTurn: {other:?}"
            ))),
        }
    }

    async fn commit_model_output(
        &self,
        turn_id: &TurnId,
        response_id: Option<String>,
        items: Vec<Item>,
        usage: Option<Usage>,
    ) -> Result<BatchSeq, CoreError> {
        self.commit_model_output_with_drain(turn_id, response_id, items, usage, false)
            .await
            .map(|r| r.batch_seq)
    }

    async fn commit_model_output_with_drain(
        &self,
        turn_id: &TurnId,
        response_id: Option<String>,
        items: Vec<Item>,
        usage: Option<Usage>,
        drain_realtime: bool,
    ) -> Result<CommitModelOutputResult, CoreError> {
        self.commit_model_output_with_drain_timed(
            turn_id,
            response_id,
            items,
            usage,
            drain_realtime,
            None,
        )
        .await
    }

    async fn commit_model_output_with_drain_timed(
        &self,
        turn_id: &TurnId,
        response_id: Option<String>,
        items: Vec<Item>,
        usage: Option<Usage>,
        drain_realtime: bool,
        duration_ms: Option<u64>,
    ) -> Result<CommitModelOutputResult, CoreError> {
        let mut ch = self.channel.lock().await;
        match ch
            .call(&WorkerToParentMessage::CommitModelOutput {
                turn_id: turn_id.clone(),
                response_id,
                items,
                usage,
                drain_realtime,
                duration_ms,
            })
            .await?
        {
            ParentToWorkerMessage::CommitModelOutputReply { result } => {
                result.map_err(CoreError::HostError)
            }
            other => Err(CoreError::HostError(format!(
                "unexpected reply to CommitModelOutput: {other:?}"
            ))),
        }
    }

    async fn commit_tool_output(
        &self,
        turn_id: &TurnId,
        call_id: &str,
        tool_name: &str,
        success: bool,
        duration_ms: u64,
        items: Vec<Item>,
    ) -> Result<BatchSeq, CoreError> {
        self.commit_tool_output_with_placeholder(
            turn_id,
            call_id,
            tool_name,
            success,
            duration_ms,
            None,
            items,
        )
        .await
    }

    async fn commit_tool_output_with_placeholder(
        &self,
        turn_id: &TurnId,
        call_id: &str,
        tool_name: &str,
        success: bool,
        duration_ms: u64,
        view_mode_placeholder: Option<String>,
        items: Vec<Item>,
    ) -> Result<BatchSeq, CoreError> {
        let mut ch = self.channel.lock().await;
        match ch
            .call(&WorkerToParentMessage::CommitToolOutput {
                turn_id: turn_id.clone(),
                call_id: call_id.to_string(),
                tool_name: tool_name.to_string(),
                success,
                duration_ms,
                view_mode_placeholder,
                items,
            })
            .await?
        {
            ParentToWorkerMessage::CommitBatchReply { result } => {
                result.map_err(CoreError::HostError)
            }
            other => Err(CoreError::HostError(format!(
                "unexpected reply to CommitToolOutput: {other:?}"
            ))),
        }
    }

    async fn emit_event(
        &self,
        turn_id: Option<TurnId>,
        event: SessionEvent,
    ) -> Result<(), CoreError> {
        let mut ch = self.channel.lock().await;
        if event.is_ephemeral_stream_delta() {
            send_jsonl(
                &mut ch.writer,
                &WorkerToParentMessage::EmitEvent {
                    turn_id,
                    event: Box::new(event),
                },
            )
            .await?;
            return Ok(());
        }
        match ch
            .call(&WorkerToParentMessage::EmitEvent {
                turn_id,
                event: Box::new(event),
            })
            .await?
        {
            ParentToWorkerMessage::EmitEventReply { result } => {
                result.map_err(CoreError::HostError)
            }
            other => Err(CoreError::HostError(format!(
                "unexpected reply to EmitEvent: {other:?}"
            ))),
        }
    }

    async fn check_permission(
        &self,
        extension_id: Option<&str>,
        capability: CapabilityRequest,
        reason: Option<String>,
    ) -> Result<PermissionOutcome, CoreError> {
        self.check_permission_with_original_path(extension_id, capability, None, reason)
            .await
    }

    async fn check_permission_with_original_path(
        &self,
        extension_id: Option<&str>,
        capability: CapabilityRequest,
        original_path: Option<PathBuf>,
        reason: Option<String>,
    ) -> Result<PermissionOutcome, CoreError> {
        let mut ch = self.channel.lock().await;
        match ch
            .call(&WorkerToParentMessage::CheckPermission {
                extension_id: extension_id.map(String::from),
                capability,
                original_path,
                reason,
            })
            .await?
        {
            ParentToWorkerMessage::CheckPermissionReply { result } => {
                result.map_err(CoreError::HostError)
            }
            other => Err(CoreError::HostError(format!(
                "unexpected reply to CheckPermission: {other:?}"
            ))),
        }
    }

    async fn drain_realtime_messages(
        &self,
        turn_id: Option<TurnId>,
    ) -> Result<DrainedRealtimeBatch, CoreError> {
        let mut ch = self.channel.lock().await;
        match ch
            .call(&WorkerToParentMessage::DrainRealtimeMessages { turn_id })
            .await?
        {
            ParentToWorkerMessage::DrainRealtimeMessagesReply { result } => {
                result.map_err(CoreError::HostError)
            }
            other => Err(CoreError::HostError(format!(
                "unexpected reply to DrainRealtimeMessages: {other:?}"
            ))),
        }
    }

    async fn manage_process(
        &self,
        extension_id: Option<&str>,
        request: ProcessActionRequest,
    ) -> Result<Option<ProcessActionResponse>, CoreError> {
        let mut ch = self.channel.lock().await;
        match ch
            .call(&WorkerToParentMessage::ManageProcess {
                extension_id: extension_id.map(String::from),
                request,
            })
            .await?
        {
            ParentToWorkerMessage::ManageProcessReply { result } => {
                result.map_err(CoreError::HostError)
            }
            other => Err(CoreError::HostError(format!(
                "unexpected reply to ManageProcess: {other:?}"
            ))),
        }
    }

    async fn query_session_history(
        &self,
        request: SessionHistoryQueryRequest,
    ) -> Result<SessionHistoryQueryResponse, CoreError> {
        let mut ch = self.channel.lock().await;
        match ch
            .call(&WorkerToParentMessage::QuerySessionHistory { request })
            .await?
        {
            ParentToWorkerMessage::QuerySessionHistoryReply { result } => {
                result.map_err(CoreError::HostError)
            }
            other => Err(CoreError::HostError(format!(
                "unexpected reply to QuerySessionHistory: {other:?}"
            ))),
        }
    }

    async fn rollover_compacted_session(
        &self,
        turn_id: Option<TurnId>,
        plan: CompactionPlan,
        compaction_prompt: String,
        summary_text: String,
        compaction_usage: Option<Usage>,
    ) -> Result<SessionId, CoreError> {
        let mut ch = self.channel.lock().await;
        match ch
            .call(&WorkerToParentMessage::RolloverCompactedSession {
                turn_id,
                plan: Box::new(plan),
                compaction_prompt,
                summary_text,
                compaction_usage,
            })
            .await?
        {
            ParentToWorkerMessage::RolloverCompactedSessionReply { result } => {
                result.map_err(CoreError::HostError)
            }
            other => Err(CoreError::HostError(format!(
                "unexpected reply to RolloverCompactedSession: {other:?}"
            ))),
        }
    }
}

struct IpcModelBackendProxy {
    channel: Arc<Mutex<WorkerIpcChannel>>,
}

#[async_trait]
impl ModelBackend for IpcModelBackendProxy {
    async fn create_response(
        &self,
        _endpoint: &ModelEndpointConfig,
        request: CreateResponseBody,
    ) -> Result<ResponseResource, CoreError> {
        let mut ch = self.channel.lock().await;
        match ch
            .call(&WorkerToParentMessage::CreateModelResponse {
                request: Box::new(request),
            })
            .await?
        {
            ParentToWorkerMessage::CreateModelResponseReply { result } => {
                result.map(|b| *b).map_err(CoreError::ResponseFailed)
            }
            other => Err(CoreError::HostError(format!(
                "unexpected reply to CreateModelResponse: {other:?}"
            ))),
        }
    }

    async fn create_response_streaming(
        &self,
        endpoint: &ModelEndpointConfig,
        request: CreateResponseBody,
        _on_delta: Option<crate::model::ModelStreamCallback>,
    ) -> Result<ResponseResource, CoreError> {
        // Parent process streams deltas directly to `CoreHost::emit_event` while executing `CreateModelResponse`.
        self.create_response(endpoint, request).await
    }
}
