# 06 · `ragents-apiserver` $\leftrightarrow$ `ragents-daemon` WebSocket 控制隧道协议

- **对应源码**：
  - 服务端隧道：`crates/ragents-apiserver/src/server/{mod.rs,tunnel.rs}`
  - 节点侧隧道客户端：`crates/ragents-client/src/tunnel.rs`
  - 协议消息定义：`crates/ragents-protocol/src/protocol.rs`
- **设计定位**：采用 **节点主动出站拨号（Outbound WebSocket）** 模式建立控制面长连接，使得位于 NAT / 家庭内网 / 私有 VPC 内的 GPU 工作站无需暴露公网监听端口即可安全接入集群控制面。

---

## 1. 建连、鉴权与连接级 Fencing 机制

### 1.1 连接建立、独立压缩上下文接口与断线重连
- **控制隧道端点**：`GET /api/v1/daemon/tunnel`（HTTP Upgrade 为 WebSocket）。
- **节点上下文拉取端点**：`GET /api/v1/daemon/sessions/{session_id}/context?mode=full&include_batches=false`（独立压缩 HTTP/REST 连接，走 `CompressionLayer` gzip/br/zstd 响应压缩，避免百 MB 级上下文载荷在单条 WebSocket 隧道上对 `Heartbeat` 造成队头阻塞）。
- **鉴权**：上述两类端点均携带 `Authorization: Bearer <token>` 或 `x-ragents-token: <token>`，由 `api-server` 统一通过 `AuthScope::DaemonTunnel`（`PrincipalKind::DaemonNode`）鉴权，与外部客户端 `AuthScope::ClientHttp` 完全隔离。
- **帧编码**：UTF-8 JSON 文本帧（分别对应 `DaemonToServerMessage` 与 `ServerToDaemonMessage`，均采用 `#[serde(tag = "type", rename_all = "snake_case")]`）。

### 1.2 连接级 Fence（`conn_id`）防脑裂与幂等重放缓存
为防止网络抖动时旧 WebSocket 连接延迟断开反杀新连接（Stale Peer Eviction），`api-server` 在 `tunnel.rs` 中实施以下保护：
1. 每次 WebSocket 升级分配全局单调递增 `conn_id`；注册节点时登记 `{ conn_id, out_tx, cancel }`。
2. 当同一 `node_id` 重连注册成功时，主动取消旧连接的 `cancel` Token；当连接退出清理 `daemon_peers` 时，**严格校验 `existing.conn_id == conn_id`** 后才移除映射。
3. **原子租约期对账**：`RegisterNode` 与 `Heartbeat` 均携带节点当前真实的 `running_activation_ids: Option<Vec<ActivationId>>`，服务端在单次存储事务中双向核对（本地已不存在的孤儿租约立即释放/标记异常，防止“幽灵占用”）。
4. **`TunnelReplyCache` 幂等缓存**：服务端按 `request_id` 缓存最多 `4096` 条 / `15` 分钟内的隧道回复，节点侧因短时重连对同一请求重发（相同 `request_id`）时可直接重放确定性结果。

---

## 2. 上行消息：`DaemonToServerMessage`（节点 $\rightarrow$ 控制面）

| 消息类型 | 触发时机 | 关键字段 | 期望回复 |
| :--- | :--- | :--- | :--- |
| `register_node` | 隧道建立后首帧 | `request_id`, `node_id`, `hostname`, `os`, `arch`, `node_spec: NodeSpec`, `installed_extensions: Vec<NodeExtensionStatus>`, `running_activation_ids?` | `Registered`（含 `lease_ttl_ms`、合并后的完整 `node: Box<Node>`、`cluster_default_model`、`extension_revision`、`effective_interceptors` 与 `cluster_artifacts`） |
| `resolve_model_provider` | 执行需要集群模型时 | `request_id`, `model?` | `ModelProviderReply`（安全下发 `ResolvedModelProvider { model_id, base_url, api_key, extra_headers, ... }`） |
| `heartbeat` | 周期心跳（通常 `< lease_ttl_ms / 3`） | `request_id`, `node_id`, `active_runners`, `running_activation_ids?`, `installed_extensions?` | `Ack`（或异常恢复指令） |
| `accept_activation` | 收到调度并准备执行前 | `request_id`, `session_id`, `activation_id`, `lease_epoch`, `effective_config: ConfigRevision`, `effective_permission: PermissionSnapshot` | `Ack` |
| `begin_turn` | 每轮 Turn 开始前 | `request_id`, `session_id`, `activation_id`, `lease_epoch`, `turn_id`, `include_context` | `BeginTurnReply`（Daemon 固定传 `include_context=false` 保持信令轻量，仅返回 `latest_usage: Option<SessionUsageAnchor>` 与 `drained_realtime` 并写入 `TurnStarted`；Turn 1 上下文经 `GET /api/v1/daemon/sessions/{session_id}/context` 走压缩 HTTP 拉取） |
| `commit_batch` | 提交 Input / 模型输出 / 工具输出 | `request_id`, `session_id`, `activation_id`, `lease_epoch`, `kind`, `turn_id?`, `response_id?`, `items`, `companion_event`, `drain_realtime` | `Ack`（含 `batch_seq` 与当 `drain_realtime=true` 时同事务排空的 `drained_realtime`） |
| `emit_event` | 发送独立生命周期事件 | `request_id`, `session_id`, `activation_id`, `lease_epoch`, `turn_id?`, `event: SessionEvent` | `Ack`（含 `resource_version`） |
| `push_realtime_message` | 节点后台进程自然退出通知等 | `request_id`, `session_id`, `activation_id?`, `content: Vec<MessageContent>` | `Ack`（入队 `Realtime` 并视状态触发唤醒） |
| `drain_realtime_messages` | 单独排空实时队列 | `request_id`, `session_id`, `activation_id`, `lease_epoch`, `turn_id?` | `RealtimeMessagesReply { drained, batch_seq? }` |
| `complete_activation` | Activation 达到终态 | `request_id`, `session_id`, `activation_id`, `lease_epoch`, `turn_id?`, `outcome: Succeeded \| Failed \| Cancelled` | `Ack`（同时触发服务端检查队列继续出队下一批） |
| `rollover_compacted_session` | 上下文压缩触发 3-Session 切换 | `request_id`, `request: RolloverCompactedSessionRequest` | `RolloverCompactedSessionReply` |
| `query_session_history` | WASM 扩展调用 `query-session-history` | `request_id`, `session_id`, `request: SessionHistoryQueryRequest` | `QuerySessionHistoryReply` |
| `node_extension_reply` | 响应服务器主动下发的扩展调用 | `request_id`, `response: NodeExtensionCallResponse` | （异步对账，无二跳回复） |
| `report_session_process_exited` | 进程脱离原 Activation 后退出补报 | `session_id`, `process: ManagedProcessInfo` | （单向事件通知，幂等落库 `BackgroundProcessExited`） |
| `list_session_processes_reply` | 响应服务端列举进程请求 | `request_id`, `response: ListSessionProcessesResponse` | （透传回 HTTP 请求端） |
| `stop_session_process_reply` | 响应服务端停止进程请求 | `request_id`, `response: StopSessionProcessResponse` | （透传回 HTTP 请求端） |

---

## 3. 下行消息：`ServerToDaemonMessage`（控制面 $\rightarrow$ 节点）

除针对上行请求的回复帧（`Registered` / `ModelProviderReply` / `Ack` / `BeginTurnReply` / `RealtimeMessagesReply` / `RolloverCompactedSessionReply` / `QuerySessionHistoryReply`）外，控制面会向节点主动推送 7 类异步指令：

1. **`dispatch_activation`**：推送新调度的 `{ session, activation, lease_epoch, cluster_system_prompt, node, effective_extensions: Vec<EffectiveExtensionSpec>, cluster_default_model?, cluster_model_provider? }`。
2. **`sync_cluster_extensions`**：当集群或节点扩展/拦截器目录发生变更时，推送最新的 `{ revision, artifacts: Vec<ResolvedExtensionArtifact>, effective_interceptors: Vec<ResolvedInterceptorSpec> }`，触发节点 `ExtensionSyncCoordinator` 按 `revision` 串行拉取/校验制品、预热 `ControlPluginRunner` 内存 `ComponentLruCache`、原子重建 `DaemonInterceptorSnapshot`，并在所有后续新 `Activation` 绑定时通过 `ActivationExtensionGuard` 保护在用 `.wasm` 不被清理（运行中 `Activation` 保持其启动时绑定的不可变快照）。
3. **`sync_node_config`**：当控制面 `PATCH /api/v1/nodes/{id}` 更新了节点可变配置或集群模型目录刷新影响了节点生效视图时，即时向在线 Daemon 推送完整 `node: Box<Node>`，Daemon 立刻刷新 `live_node`、权限缓存与扩展缓存上限。
4. **`reconcile_activation`**：下发激活态期望变更（如 `desired_phase = Cancelled` 或人工审批返回的 `interaction_responses: BTreeMap<PermissionRequestId, PermissionResolutionSpec>`）。
5. **`cleanup_session`**：当 Session 关闭或归档时通知所有相关节点清理残留后台进程与会话级临时目录。
6. **`event_notification`**：将已提交的 `SessionEventEnvelope` 广播给节点本地观察者。
7. **`node_extension_call`**：携带 `request_id` 与 `NodeExtensionCallRequest`，触发节点加载指定 `.wasm` 执行 `hook = "node.call"`。
8. **`list_session_processes` / `stop_session_process`**：透传控制面 HTTP 运维指令至节点内存中的 `ProcessManager`。

---

## 4. 节点侧隧道句柄：`DaemonTunnelHandle`

`crates/ragents-client/src/tunnel.rs` 将 WebSocket 读写拆分并向 `ragents-daemon` 暴露并发安全的异步句柄 `DaemonTunnelHandle`：
- 通过 `request_id` + `oneshot::Sender` 关联每个并发 RPC 请求的回复（自带可配置超时与重试/缓存语义）。
- 通过 `mpsc::UnboundedReceiver<DaemonPushEvent>` 将服务端主动下行事件（`DispatchActivation`、`ReconcileActivation`、`CleanupSession`、`NodeExtensionCall`、`ListSessionProcesses`、`StopSessionProcess`）串行解耦投递至 `ragents-daemon` 主事件循环。
- **注意租约与 `lease_epoch` 校验**：Daemon 在每次上报 `AcceptActivation`、`BeginTurn`、`CommitBatch`、`EmitEvent`、`CompleteActivation` 时均附带派发时的 `lease_epoch`；若节点因断网过期已被服务端重调度或标记中断，控制面立即依据过时 `lease_epoch` 拒绝写入，防止旧节点脑裂覆盖上下文。
