# 01 · `ragents-protocol` 共享原语、资源模型与事件契约

- **对应源码**：`crates/ragents-protocol/src/{ids.rs,resources/*.rs,events.rs,protocol.rs}`
- **职责定位**：作为 `ragents-apiserver`、`ragents-client`、`ragents-daemon`、`ragents-core` 以及上层应用（如 `ragents-chat`）之间的**唯一共享类型契约层**。所有结构体严禁出现历史兼容别名（`#[serde(alias = ...)]`）或上层业务概念硬编码。

---

## 1. 核心强类型标识与通用元数据

- **强类型 ID（`ids.rs`）**：`NodeId`、`SessionId`、`ActivationId`、`TurnId`、`EventId`、`CommandId`、`ProcessId`、`PermissionRequestId`、`ResourceVersion(u64)`、`Generation(u64)`、`LeaseEpoch(u64)`、`BatchSeq(u64)`、`LocalItemSeq(u64)`、`ContextPos(u64)`、`ConfigRef`、`PermissionSnapshotRef`。
- **标识符校验**：所有用户可控 ID 通过 `is_safe_identifier()` 校验（拒绝空值、路径分隔符及非法字符）。
- **`ObjectMeta`**：
  ```rust
  pub struct ObjectMeta {
      pub id: String,
      pub generation: Generation,
      pub resource_version: ResourceVersion,
      pub created_at: DateTime<Utc>,
      pub updated_at: DateTime<Utc>,
      pub labels: BTreeMap<String, String>,
      pub annotations: BTreeMap<String, String>,
  }
  ```
  其中 `labels` 与 `annotations` 可通过 `MetadataPatch` 经 `PATCH` 编辑；`id` / `generation` / `resource_version` / `created_at` / `updated_at` 对外只读。

---

## 2. 闭合资源原语模型

`ragents` 控制面收敛为闭合核心原语，不引入 CRD；长生命周期资源（`Cluster`、`Node`、`Session`、`Activation`）严格采用四段式 `snake_case` 结构 `{ metadata, spec, mut_spec, status }`：

### 2.0 `Cluster`（集群单例，固定 ID `"cluster"`）
- **`ClusterSpec`（`apiserver.toml` / 环境变量启动基线，绝对不可 `PATCH`；重启自动全量刷新，`api_key` / `api_key_env` / `extra_headers` 等凭证绝不入库也不返回）**：
  - `system_prompt`、`auto_discover_models`、`default_model`、`providers: Vec<ClusterProviderSpec>`（含 `name?`, `base_url`, `has_api_key`, `default_temperature?`, `default_max_output_tokens?`）、`models: BTreeMap<String, ClusterModelSpec>`、`lease_ttl_ms`、`repositories: Vec<ExtensionRepoEntry>`、`extensions: Vec<ClusterExtensionSpec>`、`interceptors: Vec<ClusterInterceptorSpec>`
- **`ClusterMutSpec`（控制面唯一可 `PATCH` 热更新的集群覆盖，跨 `apiserver` 重启保留；各字段支持 `Option<Option<T>>` 全量清空回退 `spec`）**：
  - `system_prompt: Option<String>`、`auto_discover_models: Option<bool>`、`default_model: Option<String>`、`models: Option<BTreeMap<String, ClusterModelMutSpec>>`（支持按 `provider` 复用不可变密钥/改参数/加别名/设 `enabled: false` 屏蔽模型）、`repositories`、`extensions`、`interceptors`（首次通过 `ragents ext` API 修改时按整段 Copy-on-First-Mutate 从当前 `spec` 复制到 `mut_spec` 脱离 `spec`，`PATCH` 传 `null` 即清空回退 `spec`）
- **`ClusterStatus`（运行态观测 + `spec` 与 `mut_spec` 合并生效视图）**：
  - `effective_system_prompt`、`effective_auto_discover_models`、`effective_default_model`、`effective_models: BTreeMap<String, ClusterModelEffectiveSpec>`、`discovered_models`、`last_models_refreshed_at`、`last_models_error`、`effective_repositories`、`effective_extensions`、`effective_interceptors`、`extension_revision`、`ready_nodes`、`total_nodes`

### 2.1 `Node`（计算节点）
- **`NodeSpec`（本地非涉密基线配置，对外不可 `PATCH`）**：
  - Daemon 每次 `RegisterNode`（启动或重连）同步刷新：`executor_mode`、`temp_root_dir`、`extensions_dir`、`parallel_enabled`、`labels: BTreeMap<String, String>`、`node_prompt`、`base_permissions: PermissionPolicyLayer`、`base_taints: Vec<Taint>`、`local_models`、`local_default_model`、`use_cluster_models`、`max_concurrent_runners`、`max_turns`、`max_tool_calls_per_turn`、`allowed_workspace_dirs`、`max_cached_extension_versions`
- **`NodeMutSpec`（控制面唯一可 `PATCH` 热更新的增量配置，跨 Daemon 重启保留）**：
  - `unschedulable`、`node_prompt_override: Option<String>`、`granted_permissions`（`AllowNode` 写入）、`workspace_permissions: BTreeMap<String, PermissionPolicyLayer>`（`AllowWorkspace` 写入）、`taints: Vec<Taint>`、`use_cluster_models: Option<bool>`、`default_model: Option<String>`、`max_concurrent_runners: Option<u32>`、`max_turns: Option<usize>`、`max_tool_calls_per_turn: Option<usize>`、`allowed_workspace_dirs: Option<Vec<String>>`、`max_cached_extension_versions: Option<usize>`、`extension_overrides: Vec<NodeExtensionOverride>`、`extra_extensions: Vec<ClusterExtensionSpec>`、`interceptor_overrides: Vec<NodeInterceptorOverride>`、`extra_interceptors: Vec<ClusterInterceptorSpec>`、`local_dev_extensions: Vec<LocalDevExtensionSpec>`
  - `NodeMutSpecPatch` 对可清空标量采用双层可选语义（`Option<Option<T>>`）：省略保持原值，`null` 清空覆盖并回退 `NodeSpec` / 集群默认
- **`Taint` & `Toleration`（K8s 风格节点污点与容忍度调度）**：
  - `Taint { key, value?, effect: TaintEffect }`，其中 `TaintEffect` 为 `no_schedule` | `prefer_no_schedule` | `no_execute`
  - `Toleration { key?, operator: Equal | Exists, value?, effect? }`（全空或 `*` 匹配全部污点）
  - 调度约束：`NoSchedule` 与 `NoExecute` 阻断未容忍的调度（含 `Pinned` 与 `Floating`）；`PreferNoSchedule` 作为优选降权排序依据（未容忍数最少优先）；控制面新增或修改 `NoExecute` 污点时立即驱逐不满足容忍度的节点上活跃激活（撤销租约并清空 `SessionStatus.bound_node_id` 重调度）
- **`NodeStatus`（运行态观测 + `spec` 与 `mut_spec` 合并生效视图）**：
  - `phase: NodePhase`（`ready` | `not_ready`）、`hostname`、`os`、`arch`、`active_runners`、`last_heartbeat_at`、`lease_expires_at`
  - 合并生效字段（`apply_merged_config` 统一计算）：`effective_labels`、`local_models`、`use_cluster_models`、`supported_models`、`default_model`、`installed_extensions: Vec<NodeExtensionStatus>`（含 `id`、`version`、`sha256`、`state: downloading | ready | failed`、`error?`）、`allowed_workspace_dirs`、`effective_node_prompt`、`effective_permissions`、`effective_taints`、`max_concurrent_runners`、`max_turns`、`max_tool_calls_per_turn`、`max_cached_extension_versions`
- **工作区路径校验**：`is_workspace_path_allowed(workspace_path, allowed_dirs)` 结合 `normalize_and_resolve_workspace_path` 解决软链接（含 macOS `/private/tmp` $\leftrightarrow$ `/tmp` 等价性）及未创建子目录校验；主从平行 Daemon 运行时继续叠加本地 `ParallelSecurityCeiling` 防止远程 `mut_spec` 越权。

### 2.2 `Session`（持久对话与执行上下文）
- **`SchedulingMode`**（tagged `"mode"`）：
  - `Pinned { node_id: NodeId, workspace_path: PathBuf }`：严格绑定机器与绝对工作目录，永不漂移。
  - `Floating { node_selector: BTreeMap<String, String> }`：由 `api-server` 调度到健康节点；首轮以 `extra_tmp_dirs[0]`（若空则 `session_tmp_dir`）为 `workspace_root`，支持故障漂移。
- **`SessionSpec`（创建定型，绝对不可 `PATCH`）**：`scheduling`、`sources: Vec<SessionSource>`（`forked_from` / `derived_from` / `summary_of` / `continued_from`）、`producer: Option<ProducerRef>`。
- **`SessionMutSpec`（可 `PATCH` 且在下次 `Activation` 或即时调度中生效）**：`desired_phase: DesiredSessionPhase`（`open` | `closed` | `archived`）、`bound_node_id: Option<NodeId>`（Floating 黏性/迁移偏好，替代旧标签魔法）、`system_prompt: Option<String>`、`model: Option<ModelRequestSpec>`、`extensions: Vec<SessionExtensionOverride>`、`permissions: PermissionPolicyLayer`、`extra_tmp_dirs: Vec<PathBuf>`、`tolerations: Vec<Toleration>`。
- **`ModelRequestSpec`**：`name`、`temperature`、`max_output_tokens`、`reasoning: Option<ReasoningConfig>`、`built_in_tools: Vec<String>`（仅透传字符串数组给 OpenResponses 端点，核心不做特定工具名语义耦合）。
- **`SessionCompactionInfo`**：记录 3-Session Rollover 链（`role: Working | CompactionWorker`、`generation`、`compacted_from_session_id`、`compaction_session_id`、`continued_in_session_id`）。
- **`SessionUsageAnchor` 与 `SessionStatus.latest_usage`**：在每次提交含真实模型 `Usage` 的 `TurnCompleted` 时，原子记录 `{ input_tokens, output_tokens, total_tokens, anchor_item_count }`（`anchor_item_count` 为模型输出批入库前的有效上下文 Item 数量）；供后续跨 Activation 恢复与上下文压缩（`compaction`）精确锚定真实上下文长度。
- **`SessionStatus.ancestor_session_ids`**：由 `ragents-apiserver` 在读取与派发 `Working` 会话时自动沿 `compacted_from_session_id` 与 `continued_from` 回溯解析最近至多 **3 个**历史祖先工作会话 ID（跳过 `CompactionWorker`）；`ragents-daemon` 仅对其在本地实际存在的 `$TMPDIR` 目录自动继承沙箱读写/工作目录与 WASI preopen 权限（不触发父目录放宽，亦不改变 `Floating` 的 `workspace_root` 判定）。

### 2.3 `SessionQueue`（Session 级双消息队列）
- **`QueueKind`**：
  - `realtime`（实时队列）：运行中 `Activation` 在 Turn 间隙（`BeginTurn`）或模型准备退出前（`CommitBatch { drain_realtime: true }`）批量原子消费；若当前空闲则批量合并消费并创建新 `Activation`。
  - `pending`（等待队列）：仅当无运行中 `Activation` 且 `realtime` 为空时，严格按 FIFO **逐条出队**（1 条消息 = 1 个独立 `Activation`）。
- **`QueueToolPolicy`**（消息级纯工具开关）：
  ```rust
  pub struct QueueToolPolicy {
      pub enabled_tools: Vec<String>,
      pub disabled_tools: Vec<String>,
  }
  ```
  - 按消息 FIFO 顺序叠加：`disabled_tools` 加入禁用集合，随后 `enabled_tools` 从禁用集合移除（显式启用覆盖先前的禁用）。
  - **严格限定在单次 `Activation` 生命周期内**，绝不跨 `Activation` 继承。
- **`SessionQueueMessage`**：`id: i64`、`session_id`、`queue_kind`、`content: Vec<MessageContent>`、`tool_policy`、`metadata`、`created_at`。
- **`DrainedRealtimeBatch`**：`items: Vec<Item>`、`tool_policies: Vec<QueueToolPolicy>`。

### 2.4 `Activation`（单轮调度与执行实例）
- **`ActivationPhase`**：
  - 活跃态：`scheduled` | `running` | `waiting_for_interaction` | `cancelling`（队列未执行态为 `queued`）
  - 终态：`succeeded` | `failed` | `cancelled` | `interrupted`
- **`ActivationSpec`（创建定型）**：`session_id`、`submission_kind`（`normal` | `continuation`）、`input: Vec<Item>`、`model_override`、`tool_policy: QueueToolPolicy`。
- **`ActivationMutSpec`（可 `PATCH`）**：`desired_phase: DesiredActivationPhase`（`running` | `cancelled`）、`interaction_responses: BTreeMap<PermissionRequestId, PermissionResolutionSpec>`。
- **`ActivationStatus`**：`phase`、`assigned_node`、`lease_epoch`、`effective_config_ref`、`effective_permission_ref`、`pending_interactions: Vec<PermissionRequest>`、`usage`、`error`、`started_at`、`finished_at`。

### 2.5 `ItemBatch` 与 `SessionEvent`
- **`ItemBatch`**：不可变上下文追加单元（`kind`: `input` | `model_output` | `tool_output`、`batch_seq`、`first_local_item_seq`、`items: Vec<Item>`、`view_mode_placeholder: Option<String>`）。
- **`SessionEventEnvelope`**：携带全局单调 `resource_version`、`event_seq`、`event_id`、`session_id`、`activation_id`、`turn_id`、`created_at` 与 `event: SessionEvent`。
- **`SessionEvent`（`#[serde(tag = "type", rename_all = "snake_case")]`）**：
  - 会话：`SessionCreated`、`SessionSpecUpdated`、`SessionClosed`、`SessionArchived`、`SessionSpawned`、`SessionCompacted`
  - 激活：`ActivationSubmitted`、`ActivationScheduled`、`ActivationRescheduled`、`ActivationStarted`、`ActivationCancellationRequested`、`ActivationCompleted`、`ActivationFailed`、`ActivationCancelled`、`ActivationInterrupted`
  - Turn 与流：`TurnStarted`、`ModelTextDelta`（瞬态，不落盘）、`ModelReasoningDelta`（瞬态，不落盘）、`TurnCompleted { response_id?, appended_batch_seq?, usage?, duration_ms?, items }`
  - 工具与权限：`ToolCallStarted`、`ToolCallFinished`、`PermissionRequested`、`PermissionResolved`
  - 队列与后台进程：`RealtimeMessagesDrained`、`SessionQueueUpdated`、`BackgroundProcessStarted`、`BackgroundProcessExited`

---

## 3. 配置、提示词与权限快照契约

### 3.1 四段式 `PromptParts` 与内容寻址 `ConfigRevision`
```rust
pub struct PromptParts {
    pub system_prompt: String,                       // 1. 集群级
    pub node_prompt: String,                         // 2. 节点级
    pub client_prompt: String,                       // 3. 会话级
    pub extension_prompts: BTreeMap<String, String>, // 4. WASM agent.prepare 追加（agents_md 居首）
}
```
`ConfigRevision` 基于规范化 JSON 计算 `cfg_sha256:{digest}`，包含 `system_prompt`、`prompt_parts`、`model`、`extensions`、`effective_tools`，**严格排除节点模型 `base_url` 与 `api_key` 等敏感凭证**。

### 3.2 `PermissionPolicyLayer` 与 `PermissionSnapshot`
- **四维能力域（`RuleSet<String>` = `{ deny, allow, default }`）与非交互评测模式**：
  - `file_read`（路径通配/前缀匹配）
  - `file_write`（允许规则同步覆盖同路径及非 `file_read.deny` / `file_write.deny` 子树的读权限）
  - `http_hosts`（域名通配匹配）
  - `command_work_dir`（路径前缀匹配）
  - `deny_on_ask: Option<bool>`：当合并结果在任一层为 `true` 时，任何原本进入 `Ask` 人工审批的请求直接以 `PermissionOutcome::Denied` 拒绝，绝不进入 `WaitingForInteraction`（适用于自动化无人值守批处理 / 评测流水线）。
- **交互审批粒度（`PermissionDecision`）**：`deny` | `allow_once` | `allow_activation` | `allow_session` | `allow_workspace` | `allow_node`。
- **审批附加语义（`PermissionResolutionSpec`）**：支持 `override_path: Option<PathBuf>`（调整授权目录）与 `message: Option<String>`（通常在 `deny` 时向 Agent 传递指导意见）。

---

## 4. 后台进程契约（`ManagedProcessInfo`）
- **`ProcessLifecycle`**：`activation`（随 Activation 终态自动终止） | `session`（跨 Activation 及 Compaction 持久存活，随 Session 关闭或手动停止终止）。
- **`ManagedProcessPhase`**：`running` | `exited` | `killed` | `timed_out`。
- **`ProcessActionRequest`**：`Start { command, wait, lifecycle, timeout_ms }` | `Status { process_id? }` | `Logs { process_id, stream, tail_lines?, offset? }` | `Stop { process_id }`。
- **运维查询响应**：`ListSessionProcessesResponse` 与 `StopSessionProcessResponse`。

---

## 5. 声明式 WASM 扩展与 4 层静态仓库契约（`extension_registry.rs`）

- **`CanonicalExtensionId`（Docker 风格命名）**：`<repo_name>:<ext_name>`（字符集 `[a-z0-9][a-z0-9_-]*`）；仅 `default:` 前缀可省略（`"shell"` $\equiv$ `"default:shell"`）；`local:<ext_name>` 保留用于节点级（`NodeMutSpec.local_dev_extensions`）本地热调试（不可写入集群仓库或 `RepoCollectionSpec`，`Session` 仅可通过 `SessionExtensionOverride` 覆盖其开关与配置）。
- **`SemVer` 与 Go 风格兼容升级**：严格遵循 `x.y.z`（无前导零）；同主版本 `x` 内向后兼容自动选最高非 yanked 版本，跨主版本需显式 `--allow-major` 或 `--to-latest`。
- **4 层静态仓库模式**：
  - L1：裸 `wasm32-wasip2` `.wasm` 二进制与 `.sha256`；
  - L2：`packages/<name>.json`（`RegistryPackageJson` / `RegistryPackageVersion`，含 `wit_version`、`wasm_url`（支持相对仓库根目录的 `blobs/...`）、`mirrors`、`sha256`、`defaults` 与纯建议性 `security.permissions_hint`）；
  - L3：`index.json`（`RegistryIndexJson`，映射包名到 `latest` / `kind` / `package_path`）；
  - L4：`collection.toml`（`RepoCollectionSpec`，支持重命名并聚合多个仓库 `ExtensionRepoEntry { name, index_url, enabled, allow?, deny? }`；其中 `allow` / `deny` 为按扩展包名匹配的白/黑名单，支持 `*` 与 `?` 通配符且 `deny` 优先级高于 `allow`）。
- **三层合并与控制面隔离**：
  - `ClusterExtensionSpec`（Tier 1，包含已锁定的 `version` / `wasm_url` / `sha256` / `allowed_dirs` / `filter_env`） $\rightarrow$ `NodeExtensionOverride` / `NodeMutSpec.extra_extensions`（Tier 2） $\rightarrow$ `SessionExtensionOverride { id, enabled?, config_patch? }`（Tier 3，仅通过 RFC 7396 `json_merge_patch` 合并配置与开关）。
  - 在 `DispatchActivation` 时统一合并为 `Vec<EffectiveExtensionSpec>`（含 `ExtensionArtifactSource::Remote` 与 `LocalDev`），Node 与 Session 层物理无法篡改远程包 URL / SHA-256 / 拦截器链。
