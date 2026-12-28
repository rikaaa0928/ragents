mod ipc_hub;
mod protocol;
mod worker;

pub use protocol::*;
pub use worker::*;

use self::ipc_hub::SharedIpcHub;
use crate::error::CoreError;
use crate::host::{CoreExecutor, CoreHost, CoreRunSpec, CoreRunSummary};
use crate::model::ModelBackend;
use async_trait::async_trait;
use ragents_protocol::TurnId;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::OnceCell;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Clone)]
pub struct SubprocessExecutor {
    worker_bin: Option<PathBuf>,
    ipc_dir: Option<PathBuf>,
    prefer_uds: bool,
    require_uds: bool,
    hub: Arc<OnceCell<Arc<SharedIpcHub>>>,
}

impl std::fmt::Debug for SubprocessExecutor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubprocessExecutor")
            .field("worker_bin", &self.worker_bin)
            .field("ipc_dir", &self.ipc_dir)
            .field("prefer_uds", &self.prefer_uds)
            .field("require_uds", &self.require_uds)
            .finish()
    }
}

impl Default for SubprocessExecutor {
    fn default() -> Self {
        Self::new()
    }
}

impl SubprocessExecutor {
    pub fn new() -> Self {
        Self {
            worker_bin: None,
            ipc_dir: None,
            prefer_uds: true,
            require_uds: false,
            hub: Arc::new(OnceCell::new()),
        }
    }

    pub fn with_worker_binary(mut self, path: impl Into<PathBuf>) -> Self {
        self.worker_bin = Some(path.into());
        self
    }

    pub fn with_ipc_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.ipc_dir = Some(dir.into());
        self.hub = Arc::new(OnceCell::new());
        self
    }

    pub fn with_prefer_uds(mut self, prefer_uds: bool) -> Self {
        self.prefer_uds = prefer_uds;
        self.hub = Arc::new(OnceCell::new());
        self
    }

    pub fn with_require_uds(mut self, require_uds: bool) -> Self {
        self.require_uds = require_uds;
        if require_uds {
            self.prefer_uds = true;
        }
        self.hub = Arc::new(OnceCell::new());
        self
    }

    async fn get_or_init_hub(&self) -> Result<Arc<SharedIpcHub>, CoreError> {
        let prefer_uds = self.prefer_uds;
        let require_uds = self.require_uds;
        let ipc_dir = self.ipc_dir.clone();
        let hub = self
            .hub
            .get_or_try_init(|| async move {
                SharedIpcHub::start(prefer_uds, require_uds, ipc_dir).await
            })
            .await?;
        Ok(hub.clone())
    }

    pub async fn shared_ipc_addr(&self) -> Result<String, CoreError> {
        let hub = self.get_or_init_hub().await?;
        Ok(hub.ipc_addr.clone())
    }

    fn resolve_worker_command(&self) -> Result<(PathBuf, bool), CoreError> {
        if let Some(ref bin) = self.worker_bin {
            return Ok((bin.clone(), true));
        }
        if let Ok(env_bin) = std::env::var("RAGENTS_WORKER_BIN") {
            let p = PathBuf::from(env_bin);
            if p.exists() {
                return Ok((p, true));
            }
        }

        let current_exe = std::env::current_exe()
            .map_err(|e| CoreError::HostError(format!("failed to resolve current_exe: {e}")))?;

        let stem = current_exe
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("");

        if stem == "ragents" || stem == "ragents-core-worker" {
            return Ok((current_exe, true));
        }

        for ancestor in current_exe.ancestors().skip(1).take(6) {
            for candidate_name in ["ragents-core-worker", "ragents"] {
                let candidate = ancestor.join(candidate_name);
                if candidate.is_file() {
                    return Ok((candidate, true));
                }
            }
        }

        Ok((current_exe, true))
    }
}

#[async_trait]
impl CoreExecutor for SubprocessExecutor {
    async fn execute(
        &self,
        run_spec: CoreRunSpec,
        host: Arc<dyn CoreHost>,
        model_backend: Arc<dyn ModelBackend>,
        cancellation: CancellationToken,
    ) -> Result<CoreRunSummary, CoreError> {
        if cancellation.is_cancelled() {
            return Err(CoreError::Cancelled);
        }

        let _ = std::fs::create_dir_all(&run_spec.workspace_root);
        let _ = std::fs::create_dir_all(&run_spec.session_tmp_dir);
        for extra_dir in &run_spec.extra_tmp_dirs {
            let _ = std::fs::create_dir_all(extra_dir);
        }

        let hub = self.get_or_init_hub().await?;
        let ipc_token = format!("tok_{}", Uuid::now_v7());
        let worker_conn_rx = hub.register_token(ipc_token.clone());

        let (worker_bin, _) = self.resolve_worker_command()?;
        let mut cmd = tokio::process::Command::new(&worker_bin);
        cmd.arg("internal-core-worker")
            .arg("--ipc-addr")
            .arg(&hub.ipc_addr)
            .arg("--ipc-token")
            .arg(&ipc_token)
            .current_dir(&run_spec.workspace_root)
            .env_remove("RAGENTS_API_KEY")
            .env_remove("RAGENTS_AUTH_TOKEN")
            .kill_on_drop(true);
        for ext in &run_spec.effective_config.extensions {
            crate::sandbox::apply_filtered_env_to_command(&mut cmd, &ext.filter_env);
        }
        #[cfg(unix)]
        {
            cmd.process_group(0);
        }

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(e) => {
                hub.remove_token(&ipc_token);
                return Err(CoreError::HostError(format!(
                    "failed to spawn subprocess worker {worker_bin:?}: {e}"
                )));
            }
        };

        let parent_endpoint = run_spec.model_endpoint.clone();
        let mut sanitized_spec = run_spec;
        sanitized_spec.model_endpoint.api_key = String::new();

        let service_res = async {
            let (mut lines, mut writer) = tokio::select! {
                res = worker_conn_rx => res.map_err(|_| CoreError::HostError("worker handshake channel dropped".into()))?,
                status = child.wait() => {
                    return Err(CoreError::HostError(format!(
                        "worker subprocess exited before connecting: {status:?}"
                    )));
                }
                _ = cancellation.cancelled() => {
                    return Err(CoreError::Cancelled);
                }
            };

            send_jsonl(
                &mut writer,
                &ParentToWorkerMessage::Start {
                    run_spec: Box::new(sanitized_spec),
                },
            )
            .await?;

            loop {
                let next_line = tokio::select! {
                    res = lines.next_line() => res.map_err(|e| CoreError::HostError(format!("ipc read error: {e}")))?,
                    _ = cancellation.cancelled() => return Err(CoreError::Cancelled),
                };

                let Some(line) = next_line else {
                    return Err(CoreError::HostError(
                        "worker subprocess closed ipc unexpectedly before Finished".into(),
                    ));
                };

                let msg: WorkerToParentMessage = serde_json::from_str(&line)?;
                match msg {
                    WorkerToParentMessage::Hello { .. } => {}
                    WorkerToParentMessage::ReportPreparedConfig {
                        extension_prompts,
                        effective_tools,
                    } => {
                        let res = tokio::select! {
                            r = host.report_prepared_config(extension_prompts, effective_tools) => r.map_err(|e| e.to_string()),
                            _ = cancellation.cancelled() => return Err(CoreError::Cancelled),
                        };
                        send_jsonl(
                            &mut writer,
                            &ParentToWorkerMessage::ReportPreparedConfigReply { result: res },
                        )
                        .await?;
                    }
                    WorkerToParentMessage::LoadEffectiveContext => {
                        let res = tokio::select! {
                            r = host.load_effective_context() => r.map_err(|e| e.to_string()),
                            _ = cancellation.cancelled() => return Err(CoreError::Cancelled),
                        };
                        send_jsonl(
                            &mut writer,
                            &ParentToWorkerMessage::EffectiveContextReply { result: res },
                        )
                        .await?;
                    }
                    WorkerToParentMessage::BeginTurn {
                        turn_id,
                        include_context,
                    } => {
                        let res = tokio::select! {
                            r = host.begin_turn(&turn_id, include_context) => r.map_err(|e| e.to_string()),
                            _ = cancellation.cancelled() => return Err(CoreError::Cancelled),
                        };
                        send_jsonl(
                            &mut writer,
                            &ParentToWorkerMessage::BeginTurnReply { result: res },
                        )
                        .await?;
                    }
                    WorkerToParentMessage::CommitModelOutput {
                        turn_id,
                        response_id,
                        items,
                        usage,
                        drain_realtime,
                        duration_ms,
                    } => {
                        let res = tokio::select! {
                            r = host.commit_model_output_with_drain_timed(&turn_id, response_id, items, usage, drain_realtime, duration_ms) => r.map_err(|e| e.to_string()),
                            _ = cancellation.cancelled() => return Err(CoreError::Cancelled),
                        };
                        send_jsonl(
                            &mut writer,
                            &ParentToWorkerMessage::CommitModelOutputReply { result: res },
                        )
                        .await?;
                    }
                    WorkerToParentMessage::CommitToolOutput {
                        turn_id,
                        call_id,
                        tool_name,
                        success,
                        duration_ms,
                        view_mode_placeholder,
                        items,
                    } => {
                        let res = tokio::select! {
                            r = host.commit_tool_output_with_placeholder(&turn_id, &call_id, &tool_name, success, duration_ms, view_mode_placeholder, items) => r.map_err(|e| e.to_string()),
                            _ = cancellation.cancelled() => return Err(CoreError::Cancelled),
                        };
                        send_jsonl(
                            &mut writer,
                            &ParentToWorkerMessage::CommitBatchReply { result: res },
                        )
                        .await?;
                    }
                    WorkerToParentMessage::EmitEvent { turn_id, event } => {
                        let is_ephemeral = event.is_ephemeral_stream_delta();
                        let res = tokio::select! {
                            r = host.emit_event(turn_id, *event) => r.map_err(|e| e.to_string()),
                            _ = cancellation.cancelled() => return Err(CoreError::Cancelled),
                        };
                        if !is_ephemeral {
                            send_jsonl(
                                &mut writer,
                                &ParentToWorkerMessage::EmitEventReply { result: res },
                            )
                            .await?;
                        }
                    }
                    WorkerToParentMessage::CheckPermission {
                        extension_id,
                        capability,
                        original_path,
                        reason,
                    } => {
                        let res = tokio::select! {
                            r = host.check_permission_with_original_path(extension_id.as_deref(), capability, original_path, reason) => r.map_err(|e| e.to_string()),
                            _ = cancellation.cancelled() => return Err(CoreError::Cancelled),
                        };
                        send_jsonl(
                            &mut writer,
                            &ParentToWorkerMessage::CheckPermissionReply { result: res },
                        )
                        .await?;
                    }
                    WorkerToParentMessage::DrainRealtimeMessages { turn_id } => {
                        let res = tokio::select! {
                            r = host.drain_realtime_messages(turn_id) => r.map_err(|e| e.to_string()),
                            _ = cancellation.cancelled() => return Err(CoreError::Cancelled),
                        };
                        send_jsonl(
                            &mut writer,
                            &ParentToWorkerMessage::DrainRealtimeMessagesReply { result: res },
                        )
                        .await?;
                    }
                    WorkerToParentMessage::ManageProcess {
                        extension_id,
                        request,
                    } => {
                        let res = tokio::select! {
                            r = host.manage_process(extension_id.as_deref(), request) => r.map_err(|e| e.to_string()),
                            _ = cancellation.cancelled() => return Err(CoreError::Cancelled),
                        };
                        send_jsonl(
                            &mut writer,
                            &ParentToWorkerMessage::ManageProcessReply { result: res },
                        )
                        .await?;
                    }
                    WorkerToParentMessage::QuerySessionHistory { request } => {
                        let res = tokio::select! {
                            r = host.query_session_history(request) => r.map_err(|e| e.to_string()),
                            _ = cancellation.cancelled() => return Err(CoreError::Cancelled),
                        };
                        send_jsonl(
                            &mut writer,
                            &ParentToWorkerMessage::QuerySessionHistoryReply { result: res },
                        )
                        .await?;
                    }
                    WorkerToParentMessage::RolloverCompactedSession {
                        turn_id,
                        plan,
                        compaction_prompt,
                        summary_text,
                        compaction_usage,
                    } => {
                        let res = tokio::select! {
                            r = host.rollover_compacted_session(
                                turn_id,
                                *plan,
                                compaction_prompt,
                                summary_text,
                                compaction_usage,
                            ) => r.map_err(|e| e.to_string()),
                            _ = cancellation.cancelled() => return Err(CoreError::Cancelled),
                        };
                        send_jsonl(
                            &mut writer,
                            &ParentToWorkerMessage::RolloverCompactedSessionReply { result: res },
                        )
                        .await?;
                    }
                    WorkerToParentMessage::CreateModelResponse { request } => {
                        let is_compaction_worker = request
                            .metadata
                            .as_ref()
                            .and_then(|m| m.get("ragents.role"))
                            .map(|s| s.as_str())
                            == Some("compaction_worker");
                        let turn_id = request
                            .metadata
                            .as_ref()
                            .and_then(|m| m.get("ragents.turn_id"))
                            .map(TurnId::new);
                        let (delta_tx, delta_rx) =
                            tokio::sync::mpsc::unbounded_channel::<crate::model::ModelStreamDelta>();
                        let cb: Option<crate::model::ModelStreamCallback> = if is_compaction_worker {
                            drop(delta_tx);
                            None
                        } else {
                            Some(Arc::new(move |delta| {
                                let _ = delta_tx.send(delta);
                            }))
                        };
                        let model_fut = async {
                            let cb = cb;
                            model_backend
                                .create_response_streaming(&parent_endpoint, *request, cb)
                                .await
                        };
                        let forward_fut = crate::runner::forward_coalesced_stream_deltas(
                            delta_rx,
                            turn_id,
                            host.as_ref(),
                        );
                        let res = tokio::select! {
                            (r, ()) = async { tokio::join!(model_fut, forward_fut) } => {
                                r.map(Box::new).map_err(|e| e.to_string())
                            }
                            _ = cancellation.cancelled() => return Err(CoreError::Cancelled),
                        };
                        send_jsonl(
                            &mut writer,
                            &ParentToWorkerMessage::CreateModelResponseReply { result: res },
                        )
                        .await?;
                    }
                    WorkerToParentMessage::Finished { result } => {
                        return result.map_err(CoreError::ToolError);
                    }
                }
            }
        }
        .await;

        hub.remove_token(&ipc_token);
        if service_res.is_err() {
            let _ = child.kill().await;
        }
        let _ = child.wait().await;
        service_res
    }
}
