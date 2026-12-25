use crate::events::{ItemBatch, ItemBatchKind, SessionEvent, SessionEventEnvelope};
use crate::ids::*;
use crate::resources::*;
use openresponses_rust::{Item, MessageContent, Usage};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

// ============================================================================
// 1. Declarative REST API Request / Response Payloads
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateSessionRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
    #[serde(default)]
    pub metadata: CreateMetadata,
    pub spec: SessionSpec,
    #[serde(default)]
    pub mut_spec: SessionMutSpec,
    /// Optional initial message enqueued into the session's Pending queue in the same transaction
    #[serde(skip_serializing_if = "Option::is_none")]
    pub initial_message: Option<EnqueueSessionMessageRequest>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateSessionResponse {
    pub session: Session,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub initial_message_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub spawned_activation_id: Option<ActivationId>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ClusterMutSpecPatch {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::resources::double_option"
    )]
    pub system_prompt: Option<Option<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::resources::double_option"
    )]
    pub auto_discover_models: Option<Option<bool>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::resources::double_option"
    )]
    pub default_model: Option<Option<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::resources::double_option"
    )]
    pub models: Option<Option<BTreeMap<String, ClusterModelMutSpec>>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::resources::double_option"
    )]
    pub repositories: Option<Option<Vec<ExtensionRepoEntry>>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::resources::double_option"
    )]
    pub extensions: Option<Option<Vec<ClusterExtensionSpec>>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::resources::double_option"
    )]
    pub interceptors: Option<Option<Vec<ClusterInterceptorSpec>>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PatchClusterRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<MetadataPatch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mut_spec: Option<ClusterMutSpecPatch>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NodeMutSpecPatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unschedulable: Option<bool>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::resources::double_option"
    )]
    pub node_prompt_override: Option<Option<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub granted_permissions: Option<PermissionPolicyLayer>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_permissions: Option<BTreeMap<String, PermissionPolicyLayer>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub taints: Option<Vec<Taint>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extension_overrides: Option<Vec<NodeExtensionOverride>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extra_extensions: Option<Vec<ClusterExtensionSpec>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interceptor_overrides: Option<Vec<NodeInterceptorOverride>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extra_interceptors: Option<Vec<ClusterInterceptorSpec>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_dev_extensions: Option<Vec<LocalDevExtensionSpec>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::resources::double_option"
    )]
    pub max_concurrent_runners: Option<Option<u32>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::resources::double_option"
    )]
    pub max_turns: Option<Option<usize>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::resources::double_option"
    )]
    pub max_tool_calls_per_turn: Option<Option<usize>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::resources::double_option"
    )]
    pub allowed_workspace_dirs: Option<Option<Vec<String>>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::resources::double_option"
    )]
    pub max_cached_extension_versions: Option<Option<usize>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::resources::double_option"
    )]
    pub default_model: Option<Option<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::resources::double_option"
    )]
    pub use_cluster_models: Option<Option<bool>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PatchNodeRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<MetadataPatch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mut_spec: Option<NodeMutSpecPatch>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SessionMutSpecPatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub desired_phase: Option<DesiredSessionPhase>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::resources::double_option"
    )]
    pub system_prompt: Option<Option<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::resources::double_option"
    )]
    pub model: Option<Option<ModelRequestSpec>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extensions: Option<Vec<SessionExtensionOverride>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permissions: Option<PermissionPolicyLayer>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::resources::double_option"
    )]
    pub bound_node_id: Option<Option<NodeId>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extra_tmp_dirs: Option<Vec<std::path::PathBuf>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tolerations: Option<Vec<Toleration>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PatchSessionRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<MetadataPatch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mut_spec: Option<SessionMutSpecPatch>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterExtensionsSnapshot {
    pub revision: u64,
    #[serde(default)]
    pub repositories: Vec<ExtensionRepoEntry>,
    #[serde(default)]
    pub extensions: Vec<ClusterExtensionSpec>,
    #[serde(default)]
    pub interceptors: Vec<ClusterInterceptorSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstallClusterExtensionRequest {
    pub id: CanonicalExtensionId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_req: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wasm_url: Option<String>,
    #[serde(default)]
    pub mirrors: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<SemVer>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wit_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_dirs: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter_env: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstallClusterExtensionResponse {
    pub extension: ClusterExtensionSpec,
    pub permissions_hint: PermissionsHint,
    pub revision: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpgradeClusterExtensionRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<CanonicalExtensionId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_major: Option<u64>,
    #[serde(default)]
    pub to_latest: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpgradeClusterExtensionResponse {
    pub upgraded: Vec<ClusterExtensionSpec>,
    pub skipped: Vec<String>,
    pub revision: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PatchClusterExtensionRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_patch: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_dirs: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter_env: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpsertExtensionRepoRequest {
    pub name: String,
    pub index_url: String,
    #[serde(default = "default_true_flag")]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allow: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deny: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RenameExtensionRepoRequest {
    pub new_name: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ImportRepoCollectionRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collection_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collection: Option<RepoCollectionSpec>,
    #[serde(default)]
    pub replace: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpsertClusterInterceptorRequest {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extension_id: Option<CanonicalExtensionId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_req: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wasm_url: Option<String>,
    #[serde(default)]
    pub mirrors: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<SemVer>,
    #[serde(default)]
    pub allowed_dirs: Vec<std::path::PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook_endpoint: Option<String>,
    #[serde(default)]
    pub hooks: Vec<crate::extensions::DaemonHookKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fail_policy: Option<crate::extensions::ExtensionFailPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnqueueSessionMessageRequest {
    pub content: Vec<MessageContent>,
    #[serde(default)]
    pub tool_policy: QueueToolPolicy,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_override: Option<ModelRequestSpec>,
}

impl EnqueueSessionMessageRequest {
    pub fn from_text(text: impl Into<String>) -> Self {
        Self {
            content: vec![MessageContent::InputText { text: text.into() }],
            tool_policy: QueueToolPolicy::default(),
            metadata: BTreeMap::new(),
            model_override: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnqueueSessionMessageResponse {
    pub message: SessionQueueMessage,
    pub target_session_id: SessionId,
    pub queue_kind: QueueKind,
    pub realtime_count: usize,
    pub pending_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spawned_activation_id: Option<ActivationId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionQueuesResponse {
    pub session_id: SessionId,
    #[serde(default)]
    pub realtime: Vec<SessionQueueMessage>,
    #[serde(default)]
    pub pending: Vec<SessionQueueMessage>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WithdrawSessionQueueMessageResponse {
    pub removed_message: SessionQueueMessage,
    pub session_id: SessionId,
    pub realtime_count: usize,
    pub pending_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResumeSessionResponse {
    pub session: Session,
    pub activation: Activation,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ActivationMutSpecPatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub desired_phase: Option<DesiredActivationPhase>,
    #[serde(default)]
    pub interaction_responses: BTreeMap<PermissionRequestId, PermissionResolutionSpec>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PatchActivationRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<MetadataPatch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mut_spec: Option<ActivationMutSpecPatch>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContentFetchMode {
    #[default]
    Full,
    View,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ContextQuery {
    #[serde(default)]
    pub mode: ContentFetchMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_batches: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionContextResponse {
    pub session_id: SessionId,
    pub resource_version: ResourceVersion,
    pub effective_items: Vec<Item>,
    #[serde(default)]
    pub local_batches: Vec<ItemBatch>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WatchQuery {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub after_rv: Option<u64>,
    #[serde(default)]
    pub mode: ContentFetchMode,
}

// ============================================================================
// 2. Daemon <-> API Server WebSocket Tunnel Messages
// ============================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum DaemonToServerMessage {
    RegisterNode {
        request_id: String,
        node_id: NodeId,
        hostname: String,
        os: String,
        arch: String,
        #[serde(default)]
        node_spec: Box<NodeSpec>,
        #[serde(default)]
        installed_extensions: Vec<NodeExtensionStatus>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        running_activation_ids: Option<Vec<ActivationId>>,
    },
    /// Daemon queries `api-server` for the OpenResponses provider credentials/defaults of a cluster model
    ResolveModelProvider {
        request_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
    },
    Heartbeat {
        request_id: String,
        node_id: NodeId,
        active_runners: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        running_activation_ids: Option<Vec<ActivationId>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        installed_extensions: Option<Vec<NodeExtensionStatus>>,
    },
    /// Daemon claims a scheduled activation, reporting merged effective ConfigRevision & PermissionSnapshot
    AcceptActivation {
        request_id: String,
        session_id: SessionId,
        activation_id: ActivationId,
        lease_epoch: LeaseEpoch,
        effective_config: Box<ConfigRevision>,
        effective_permission: Box<PermissionSnapshot>,
    },
    /// Daemon commits a prepared Input, ModelOutput, or ToolOutput batch along with its pairing event
    CommitBatch {
        request_id: String,
        session_id: SessionId,
        activation_id: ActivationId,
        lease_epoch: LeaseEpoch,
        kind: ItemBatchKind,
        #[serde(skip_serializing_if = "Option::is_none")]
        turn_id: Option<TurnId>,
        #[serde(skip_serializing_if = "Option::is_none")]
        response_id: Option<String>,
        items: Vec<Item>,
        companion_event: BatchCompanionEvent,
        #[serde(default)]
        drain_realtime: bool,
    },
    /// Daemon begins a Turn: atomically drains pending real-time messages, emits `TurnStarted`,
    /// and optionally fetches the full effective context (for Turn 1).
    BeginTurn {
        request_id: String,
        session_id: SessionId,
        activation_id: ActivationId,
        lease_epoch: LeaseEpoch,
        turn_id: TurnId,
        #[serde(default)]
        include_context: bool,
    },
    /// Daemon emits a standalone lifecycle event (e.g. TurnStarted, ToolCallStarted, PermissionRequested)
    EmitEvent {
        request_id: String,
        session_id: SessionId,
        activation_id: ActivationId,
        lease_epoch: LeaseEpoch,
        #[serde(skip_serializing_if = "Option::is_none")]
        turn_id: Option<TurnId>,
        event: SessionEvent,
    },
    /// Daemon pushes a real-time notification (e.g. background process exit) into the session's real-time message queue on `api-server`
    PushRealtimeMessage {
        request_id: String,
        session_id: SessionId,
        #[serde(skip_serializing_if = "Option::is_none")]
        activation_id: Option<ActivationId>,
        content: Vec<MessageContent>,
    },
    /// Daemon drains all pending real-time messages for the session in one atomic batch at the start of a Turn
    DrainRealtimeMessages {
        request_id: String,
        session_id: SessionId,
        activation_id: ActivationId,
        lease_epoch: LeaseEpoch,
        #[serde(skip_serializing_if = "Option::is_none")]
        turn_id: Option<TurnId>,
    },
    /// Daemon completes an activation (Succeeded, Failed, or Cancelled)
    CompleteActivation {
        request_id: String,
        session_id: SessionId,
        activation_id: ActivationId,
        lease_epoch: LeaseEpoch,
        #[serde(skip_serializing_if = "Option::is_none")]
        turn_id: Option<TurnId>,
        outcome: ActivationTerminalOutcome,
    },
    /// Daemon commits a 3-session context compaction rollover (`from_session -> compaction_session -> continued_session`)
    RolloverCompactedSession {
        request_id: String,
        request: Box<RolloverCompactedSessionRequest>,
    },
    /// Daemon queries sibling/ancestor session history scoped to the caller session's workspace
    QuerySessionHistory {
        request_id: String,
        session_id: SessionId,
        request: Box<SessionHistoryQueryRequest>,
    },
    /// Daemon replies to a `NodeExtensionCall` request from `api-server`
    NodeExtensionReply {
        request_id: String,
        response: Box<NodeExtensionCallResponse>,
    },
    /// Daemon notifies `api-server` when a session background process finishes after its original activation ended or across compaction
    ReportSessionProcessExited {
        session_id: SessionId,
        process: ManagedProcessInfo,
    },
    /// Daemon replies to `ListSessionProcesses`
    ListSessionProcessesReply {
        request_id: String,
        response: Box<ListSessionProcessesResponse>,
    },
    /// Daemon replies to `StopSessionProcess`
    StopSessionProcessReply {
        request_id: String,
        response: Box<StopSessionProcessResponse>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeExtensionCallRequest {
    pub extension: String,
    #[serde(default)]
    pub config: serde_json::Value,
    #[serde(default)]
    pub payload: serde_json::Value,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeExtensionCallResponse {
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default)]
    pub output: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RolloverCompactedSessionRequest {
    pub from_session_id: SessionId,
    pub from_activation_id: ActivationId,
    pub lease_epoch: LeaseEpoch,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<TurnId>,
    pub summarized_through_pos: ContextPos,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kept_from_pos: Option<ContextPos>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kept_through_pos: Option<ContextPos>,
    pub tokens_before: u64,
    pub compaction_prompt: String,
    pub summary_text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compaction_usage: Option<Usage>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RolloverCompactedSessionResponse {
    pub from_session: Session,
    pub compaction_session: Session,
    pub continued_session: Session,
    pub continued_activation: Activation,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BatchCompanionEvent {
    InputSubmitted,
    TurnCompleted {
        #[serde(skip_serializing_if = "Option::is_none")]
        response_id: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        usage: Option<Usage>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        duration_ms: Option<u64>,
    },
    ToolCallFinished {
        call_id: String,
        name: String,
        success: bool,
        duration_ms: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        view_mode_placeholder: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum ActivationTerminalOutcome {
    Succeeded {
        #[serde(skip_serializing_if = "Option::is_none")]
        usage: Option<Usage>,
    },
    Failed {
        error: String,
    },
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[allow(clippy::large_enum_variant)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerToDaemonMessage {
    Registered {
        request_id: String,
        node_id: NodeId,
        lease_ttl_ms: u64,
        resource_version: ResourceVersion,
        node: Box<Node>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cluster_default_model: Option<String>,
        #[serde(default)]
        extension_revision: u64,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        effective_interceptors: Vec<ResolvedInterceptorSpec>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        cluster_artifacts: Vec<ResolvedExtensionArtifact>,
    },
    /// Broadcast whenever cluster/node extension declarations change so daemons can
    /// asynchronously pre-download artifacts, enforce retention GC, and rebuild interceptor snapshots.
    SyncClusterExtensions {
        revision: u64,
        #[serde(default)]
        artifacts: Vec<ResolvedExtensionArtifact>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        effective_interceptors: Vec<ResolvedInterceptorSpec>,
    },
    /// Pushes updated Node (`metadata` / `spec` / `mut_spec` / merged `status`) to an online daemon in real time.
    SyncNodeConfig { node: Box<Node> },
    ModelProviderReply {
        request_id: String,
        ok: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        provider: Option<ResolvedModelProvider>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    Ack {
        request_id: String,
        ok: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        resource_version: Option<ResourceVersion>,
        #[serde(skip_serializing_if = "Option::is_none")]
        batch_seq: Option<BatchSeq>,
        #[serde(skip_serializing_if = "Option::is_none")]
        spawned_session_id: Option<SessionId>,
        #[serde(default)]
        drained_realtime: DrainedRealtimeBatch,
        #[serde(skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    BeginTurnReply {
        request_id: String,
        ok: bool,
        #[serde(default)]
        drained_realtime: DrainedRealtimeBatch,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        effective_items: Option<Vec<Item>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        latest_usage: Option<SessionUsageAnchor>,
        #[serde(skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    RealtimeMessagesReply {
        request_id: String,
        ok: bool,
        #[serde(default)]
        drained: DrainedRealtimeBatch,
        #[serde(skip_serializing_if = "Option::is_none")]
        batch_seq: Option<BatchSeq>,
        #[serde(skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    RolloverCompactedSessionReply {
        request_id: String,
        ok: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        response: Option<Box<RolloverCompactedSessionResponse>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    QuerySessionHistoryReply {
        request_id: String,
        response: Box<SessionHistoryQueryResponse>,
    },
    /// Server pushes a newly scheduled activation to this daemon
    DispatchActivation {
        session: Box<Session>,
        activation: Box<Activation>,
        lease_epoch: LeaseEpoch,
        #[serde(default)]
        cluster_system_prompt: String,
        node: Box<Node>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cluster_default_model: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cluster_model_provider: Option<ResolvedModelProvider>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        effective_extensions: Vec<EffectiveExtensionSpec>,
    },
    /// Server pushes declarative spec updates (e.g. desired_phase=Cancelled or permission resolutions)
    ReconcileActivation {
        session_id: SessionId,
        activation_id: ActivationId,
        lease_epoch: LeaseEpoch,
        desired_phase: DesiredActivationPhase,
        #[serde(default)]
        interaction_responses: BTreeMap<PermissionRequestId, PermissionResolutionSpec>,
    },
    /// Server instructs daemon to clean up all background processes and temporary resources for a closed/archived session
    CleanupSession { session_id: SessionId },
    /// Server notifies daemon that a session Event was committed (useful for local observers)
    EventNotification { envelope: Box<SessionEventEnvelope> },
    /// Server invokes a stateless WASM extension (`node.call`) on this node
    NodeExtensionCall {
        request_id: String,
        request: NodeExtensionCallRequest,
    },
    /// Server requests current managed background processes for a session
    ListSessionProcesses {
        request_id: String,
        session_id: SessionId,
    },
    /// Server requests stopping a managed background process for a session
    StopSessionProcess {
        request_id: String,
        session_id: SessionId,
        process_id: String,
    },
}

fn default_true_flag() -> bool {
    true
}
