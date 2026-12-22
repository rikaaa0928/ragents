use crate::error::CoreError;
use crate::model::ModelBackend;
use async_trait::async_trait;
use openresponses_rust::{Item, Usage};
use ragents_protocol::*;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum PermissionOutcome {
    Allowed {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        effective_capability: Option<CapabilityRequest>,
        #[serde(default = "default_persist_true")]
        persist_in_activation: bool,
    },
    Denied {
        reason: String,
    },
}

fn default_persist_true() -> bool {
    true
}

impl PermissionOutcome {
    pub fn allowed() -> Self {
        Self::Allowed {
            effective_capability: None,
            persist_in_activation: true,
        }
    }

    pub fn allowed_with(cap: CapabilityRequest, persist_in_activation: bool) -> Self {
        Self::Allowed {
            effective_capability: Some(cap),
            persist_in_activation,
        }
    }
}

/// Node-local OpenResponses endpoint credentials injected by `agent-daemon`.
/// Never serialized into `ConfigRevision` or sent to `api-server`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ModelEndpointConfig {
    pub base_url: String,
    pub api_key: String,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub extra_headers: std::collections::BTreeMap<String, String>,
}

pub const DEFAULT_MAX_TOOL_CALLS_PER_TURN: usize = 10;

pub fn default_max_tool_calls_per_turn() -> Option<usize> {
    Some(DEFAULT_MAX_TOOL_CALLS_PER_TURN)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CoreRunSpec {
    pub session_id: SessionId,
    pub activation_id: ActivationId,
    pub workspace_root: PathBuf,
    pub session_tmp_dir: PathBuf,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_tmp_dirs: Vec<PathBuf>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ancestor_tmp_dirs: Vec<PathBuf>,
    pub effective_config: ConfigRevision,
    #[serde(default)]
    pub effective_permissions: PermissionPolicyLayer,
    #[serde(default)]
    pub tool_policy: QueueToolPolicy,
    pub model_endpoint: ModelEndpointConfig,
    pub max_turns: Option<usize>,
    #[serde(default = "default_max_tool_calls_per_turn")]
    pub max_tool_calls_per_turn: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CoreRunSummary {
    pub activation_id: ActivationId,
    pub final_text: String,
    pub total_usage: Option<Usage>,
    pub turns_executed: usize,
    pub last_turn_id: Option<TurnId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compacted_into_session_id: Option<SessionId>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct BeginTurnOutput {
    #[serde(default)]
    pub drained_realtime: DrainedRealtimeBatch,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_items: Option<Vec<Item>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_usage: Option<SessionUsageAnchor>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CommitModelOutputResult {
    pub batch_seq: BatchSeq,
    #[serde(default)]
    pub drained_realtime: DrainedRealtimeBatch,
}

#[async_trait]
pub trait CoreHost: Send + Sync {
    async fn load_effective_context(&self) -> Result<Vec<Item>, CoreError>;

    /// Atomically begins a Turn: drains pending real-time messages, emits `TurnStarted`,
    /// and optionally returns the full effective context (on Turn 1 when `include_context` is true).
    async fn begin_turn(
        &self,
        turn_id: &TurnId,
        include_context: bool,
    ) -> Result<BeginTurnOutput, CoreError> {
        let drained_realtime = self.drain_realtime_messages(Some(turn_id.clone())).await?;
        let effective_items = if include_context {
            Some(self.load_effective_context().await?)
        } else {
            None
        };
        self.emit_event(Some(turn_id.clone()), SessionEvent::TurnStarted)
            .await?;
        Ok(BeginTurnOutput {
            drained_realtime,
            effective_items,
            latest_usage: None,
        })
    }

    /// Reports the prepared extension prompts and effective tool names right after `agent.prepare`.
    async fn report_prepared_config(
        &self,
        _extension_prompts: std::collections::BTreeMap<String, String>,
        _effective_tools: Vec<String>,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn commit_model_output(
        &self,
        turn_id: &TurnId,
        response_id: Option<String>,
        items: Vec<Item>,
        usage: Option<Usage>,
    ) -> Result<BatchSeq, CoreError>;

    /// Commits model output and optionally drains any real-time messages that arrived during the turn
    /// in a single atomic round-trip.
    async fn commit_model_output_with_drain(
        &self,
        turn_id: &TurnId,
        response_id: Option<String>,
        items: Vec<Item>,
        usage: Option<Usage>,
        drain_realtime: bool,
    ) -> Result<CommitModelOutputResult, CoreError> {
        let batch_seq = self
            .commit_model_output(turn_id, response_id, items, usage)
            .await?;
        let drained_realtime = if drain_realtime {
            self.drain_realtime_messages(None).await?
        } else {
            DrainedRealtimeBatch::default()
        };
        Ok(CommitModelOutputResult {
            batch_seq,
            drained_realtime,
        })
    }

    async fn commit_model_output_with_drain_timed(
        &self,
        turn_id: &TurnId,
        response_id: Option<String>,
        items: Vec<Item>,
        usage: Option<Usage>,
        drain_realtime: bool,
        _duration_ms: Option<u64>,
    ) -> Result<CommitModelOutputResult, CoreError> {
        self.commit_model_output_with_drain(turn_id, response_id, items, usage, drain_realtime)
            .await
    }

    async fn commit_tool_output(
        &self,
        turn_id: &TurnId,
        call_id: &str,
        tool_name: &str,
        success: bool,
        duration_ms: u64,
        items: Vec<Item>,
    ) -> Result<BatchSeq, CoreError>;

    async fn commit_tool_output_with_placeholder(
        &self,
        turn_id: &TurnId,
        call_id: &str,
        tool_name: &str,
        success: bool,
        duration_ms: u64,
        _view_mode_placeholder: Option<String>,
        items: Vec<Item>,
    ) -> Result<BatchSeq, CoreError> {
        self.commit_tool_output(turn_id, call_id, tool_name, success, duration_ms, items)
            .await
    }

    async fn emit_event(
        &self,
        turn_id: Option<TurnId>,
        event: SessionEvent,
    ) -> Result<(), CoreError>;

    async fn check_permission(
        &self,
        extension_id: Option<&str>,
        capability: CapabilityRequest,
        reason: Option<String>,
    ) -> Result<PermissionOutcome, CoreError>;

    async fn check_permission_with_original_path(
        &self,
        extension_id: Option<&str>,
        capability: CapabilityRequest,
        original_path: Option<PathBuf>,
        reason: Option<String>,
    ) -> Result<PermissionOutcome, CoreError> {
        let _ = original_path;
        self.check_permission(extension_id, capability, reason)
            .await
    }

    /// Drains all pending real-time messages for this session at the start of a Turn (or before loop exit).
    async fn drain_realtime_messages(
        &self,
        _turn_id: Option<TurnId>,
    ) -> Result<DrainedRealtimeBatch, CoreError> {
        Ok(DrainedRealtimeBatch::default())
    }

    /// Delegates background process management (`wait=false`, `status`, `logs`, `stop`) to the host daemon.
    /// Returns `Ok(None)` if the host prefers `HostState` to handle it with its local `ProcessManager`.
    async fn manage_process(
        &self,
        _extension_id: Option<&str>,
        _request: ProcessActionRequest,
    ) -> Result<Option<ProcessActionResponse>, CoreError> {
        Ok(None)
    }

    /// Queries sibling/ancestor session history scoped to the current session's workspace.
    async fn query_session_history(
        &self,
        _request: SessionHistoryQueryRequest,
    ) -> Result<SessionHistoryQueryResponse, CoreError> {
        Ok(SessionHistoryQueryResponse {
            ok: false,
            error: Some("query_session_history is not supported by this CoreHost".into()),
            ..Default::default()
        })
    }

    /// Commits a 3-session context compaction rollover (`from_session -> compaction_session -> continued_session`)
    /// and returns the newly created `continued_session_id`.
    async fn rollover_compacted_session(
        &self,
        _turn_id: Option<TurnId>,
        _plan: CompactionPlan,
        _compaction_prompt: String,
        _summary_text: String,
        _compaction_usage: Option<Usage>,
    ) -> Result<SessionId, CoreError> {
        Err(CoreError::HostError(
            "rollover_compacted_session is not supported by this CoreHost".into(),
        ))
    }
}

#[async_trait]
pub trait CoreExecutor: Send + Sync {
    async fn execute(
        &self,
        run_spec: CoreRunSpec,
        host: Arc<dyn CoreHost>,
        model_backend: Arc<dyn ModelBackend>,
        cancellation: CancellationToken,
    ) -> Result<CoreRunSummary, CoreError>;
}
