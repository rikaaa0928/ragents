# 07 · `ragents-daemon` $\leftrightarrow$ `ragents-core` 执行宿主与子进程 IPC 接口

- **对应源码**：
  - 核心执行抽象：`crates/ragents-core/src/host.rs`、`crates/ragents-core/src/model.rs`
  - 节点宿主实现：`crates/ragents-daemon/src/daemon/{host.rs,mod.rs}`、`crates/ragents-daemon/src/permission.rs`
  - 子进程 IPC：`crates/ragents-core/src/subprocess/{mod.rs,protocol.rs,worker.rs}`、`crates/ragents-core/src/bin/ragents_core_worker.rs`
- **设计定位**：`ragents-core` 不直接持有网络拓扑、WebSocket 隧道或持久化存储，而是通过 **`CoreExecutor` + `CoreHost` + `ModelBackend`** 三个正交异步 Trait 与外部宿主解耦。生产环境中 `ragents-daemon` 默认以 **`SubprocessExecutor`（每 Activation 独立 OS 子进程 `ragents-core-worker`）** 模式启动内核，实现故障崩溃隔离与环境变量零泄露。

---

## 1. 模块边界 Trait 契约

### 1.1 执行入口：`CoreExecutor`
```rust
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
```
- **标准实现**：
  - `InProcessExecutor`：在同一 Tokio 运行时内直接调用 `AgentCore::run`（适用于单元测试与单机嵌入）。
  - `SubprocessExecutor`：拉起独立子进程执行 `ragents-core-worker`，并在父进程内通过 `SharedIpcHub` 将子进程所有 RPC 透明转发回 `DaemonCoreHost` 与 `InterceptedModelBackend`。

### 1.2 执行参数与凭证：`CoreRunSpec`
- `session_id`、`activation_id`
- **三层沙箱路径**：`workspace_root`、会话私有 `session_tmp_dir`（注入子进程 `$TMPDIR`）、共享 `extra_tmp_dirs`，以及本地真实存在的最近 3 个祖先工作会话临时目录 `ancestor_tmp_dirs`（按需放行读/写/工作目录但不自动创建不存在目录）
- **配置与权限快照**：`effective_config: ConfigRevision`、`effective_permissions: PermissionPolicyLayer`、`tool_policy: QueueToolPolicy`、`max_turns`、`max_tool_calls_per_turn`（默认 `Some(10)`，对应 `daemon.toml` 中 `0` 表示关闭）
- **模型端点凭证（`ModelEndpointConfig`）**：`{ base_url, api_key, extra_headers }` —— 仅在节点内存/一次性通道传给本次执行内核，**绝不落盘进 `ConfigRevision` 或回传 `api-server`**。

### 1.3 宿主反向回调接口：`CoreHost`
`ragents-core` 在 ReAct 循环内部通过 `CoreHost` 向 `ragents-daemon`（即 `DaemonCoreHost`）请求控制面协同与宿主机能力：
- **上下文与 Turn 生命周期**：
  - `load_effective_context()`
  - `begin_turn(turn_id, include_context) -> BeginTurnOutput { drained_realtime, effective_items?, latest_usage? }`
  - `report_prepared_config(extension_prompts, effective_tools)`（`agent.prepare` 结束后立即将最终 4 段式提示词和过滤后工具清单回写控制面）
  - `commit_model_output(...)` / `commit_model_output_with_drain(..., drain_realtime)` / `commit_model_output_with_drain_timed(..., drain_realtime, duration_ms?)`
  - `commit_tool_output(...)` / `commit_tool_output_with_placeholder(..., view_mode_placeholder, items)`
  - `drain_realtime_messages(turn_id?) -> DrainedRealtimeBatch`
  - `emit_event(turn_id?, SessionEvent)`
- **权限、历史与进程协同**：
  - `check_permission` / `check_permission_with_original_path(extension_id?, capability, original_path?, reason?) -> PermissionOutcome`
  - `manage_process(extension_id?, ProcessActionRequest) -> Option<ProcessActionResponse>`
  - `query_session_history(SessionHistoryQueryRequest) -> SessionHistoryQueryResponse`
  - `rollover_compacted_session(turn_id?, plan, compaction_prompt, summary_text, compaction_usage?) -> SessionId`

### 1.4 模型后端抽象：`ModelBackend`
```rust
#[async_trait]
pub trait ModelBackend: Send + Sync {
    async fn create_response(&self, endpoint: &ModelEndpointConfig, request: CreateResponseBody) -> Result<ResponseResource, CoreError>;
    async fn create_response_raw(&self, endpoint: &ModelEndpointConfig, request_json: Value) -> Result<ResponseResource, CoreError>;
    async fn create_response_streaming(&self, ..., on_delta: Option<ModelStreamCallback>) -> Result<ResponseResource, CoreError>;
    async fn create_response_raw_streaming(&self, ..., on_delta: Option<ModelStreamCallback>) -> Result<ResponseResource, CoreError>;
}
```
在 `ragents-daemon` 中由 `InterceptedModelBackend` 实现，在调用 `OpenResponsesHttpBackend` 前后自动编排 `DaemonInterceptorChain` 的 `before_model_request` / `after_model_response` 钩子。

---

## 2. `DaemonCoreHost` 5 层权限裁决与同步流

当 `ragents-core`（含 WASM `request-permission`、WASI 拦截器或 `ProcessManager` OS 沙箱违例捕获）触发 `check_permission_with_original_path` 时，`DaemonCoreHost` 按严格顺序裁决：
1. **显式 Deny 快速拦截**：任意策略层命中 `deny` 直接返回 `PermissionOutcome::Denied { reason }`（`file_read.deny` 始终具有最高一票否决权）。
2. **`DaemonInterceptorChain::evaluate_permission`**：若返回 `Allow` / `Deny` 立即采纳；若返回 `Ask` 跳过静态规则直达人工确认；若 `Abstain` 继续向下。
3. **动态内存授权与静态 5 层策略**：
   - 依次检查 `activation_grants`、`session_grants`、`workspace_grants`、`node_grants` 及合并后 `effective_policy`（内置受控三层目录 $\rightarrow$ 节点基线 $\rightarrow$ 节点授权 $\rightarrow$ 工作区授权 $\rightarrow$ 会话授权）。
   - `FileWrite` 授权自动覆盖同路径及未受 `deny` 保护子树的 `FileRead`。
4. **人工交互审批（`PermissionRequested`）**：
   - 使用 `permission_ask_lock` **串行序列化并行权限询问**，避免多个并发安全工具同时弹窗导致竞态重复提问。
   - 若请求来自显式 `request-permission`，禁止 `AllowOnce`。
   - 推送 `SessionEvent::PermissionRequested` 并等待 `ReconcileActivation` 送达 `PermissionResolutionSpec`（若包含 `message`，在 `Denied { reason }` 中完整附带用户反馈给模型）。
5. **持久策略回写与子进程沙箱同步**：
   - `AllowSession` $\rightarrow$ `PATCH /api/v1/sessions/{id}`
   - `AllowWorkspace` / `AllowNode` $\rightarrow$ `PATCH /api/v1/nodes/{id}`
   - 同步更新 `SandboxState`（使得子进程沙箱及后续命令立即生效）。

---

## 3. 子进程 IPC 协议（`ragents-daemon` $\leftrightarrow$ `ragents-core-worker`）

### 3.1 传输层与进程隔离
- **连接复用 Hub**：每个 `SubprocessExecutor` 实例启动一个 `SharedIpcHub`（Unix 优先绑定 `/tmp/ragents-ipc/d_<pid>_<seq>.sock`，回退 `127.0.0.1:0` TCP）。
- **凭证传递**：父进程仅为子进程注入 `RAGENTS_IPC_ADDR` 与随机一次性 `RAGENTS_IPC_TOKEN`（并通过 `filter_env` 剥离扩展敏感环境变量），子进程首帧发送 `Hello { ipc_token }` 完成多路复用绑定后，父进程下发 `Start { run_spec }`（`ModelEndpointConfig` 不进入操作系统环境变量或命令行参数，仅走受限单次流通道）。
- **消息帧格式**：双向单行 JSON（NDJSON）。

### 3.2 `WorkerToParentMessage` / `ParentToWorkerMessage` 映射
| `WorkerToParentMessage`（子 $\rightarrow$ 父） | `ParentToWorkerMessage`（父 $\rightarrow$ 子） | 用途 |
| :--- | :--- | :--- |
| `hello { ipc_token }` | `start { run_spec }` | 身份握手与激活启动 |
| `report_prepared_config { extension_prompts, effective_tools }` | `report_prepared_config_reply { result }` | 上报 `agent.prepare` 产物 |
| `load_effective_context` | `effective_context_reply { result }` | 获取初始上下文 |
| `begin_turn { turn_id, include_context }` | `begin_turn_reply { result }` | 原子 Turn 启动与实时队列拉取 |
| `commit_model_output { turn_id, response_id?, items, usage?, drain_realtime, duration_ms? }` | `commit_model_output_reply { result }` | 提交模型响应、耗时与退出前排空 |
| `commit_tool_output { turn_id, call_id, tool_name, success, duration_ms, view_mode_placeholder?, items }` | `commit_batch_reply { result }` | 提交工具执行产物 |
| `emit_event { turn_id?, event }` | `emit_event_reply { result }` | 转发流式增量/权限请求/工具状态事件 |
| `check_permission { extension_id?, capability, original_path?, reason? }` | `check_permission_reply { result }` | 委派宿主执行权限与审批裁决 |
| `drain_realtime_messages { turn_id? }` | `drain_realtime_messages_reply { result }` | 独立拉取实时队列 |
| `manage_process { extension_id?, request }` | `manage_process_reply { result }` | 代理后台命令执行与进程池管理（跨激活进程归 Daemon 所有） |
| `query_session_history { request }` | `query_session_history_reply { result }` | 透传工作区历史查询 |
| `rollover_compacted_session { turn_id?, plan, compaction_prompt, summary_text, compaction_usage? }` | `rollover_compacted_session_reply { result }` | 提交 3-Session 上下文压缩切换 |
| `create_model_response { request }` | `create_model_response_reply { result }` | **模型代理调用**：所有大模型 HTTP 请求均通过 IPC 回到父进程执行（以应用 `DaemonInterceptor` 并保护 `api_key`） |
| `finished { result }` | （连接关闭） | 子进程上报 `CoreRunSummary` 或错误并优雅退出 |
