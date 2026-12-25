# 05 · `ragents-apiserver` $\leftrightarrow$ `ragents-client`（及上游 HTTP 调用方）交互接口

- **对应源码**：
  - 服务端路由与处理器：`crates/ragents-apiserver/src/server/{mod.rs,http.rs}`
  - 客户端 SDK：`crates/ragents-client/src/http.rs`（`RagentsHttpClient`）
  - 共享协议结构：`crates/ragents-protocol/src/protocol.rs`
- **设计定位**：`ragents-apiserver` 向外部业务后端（如 `ragents-chat`）与 CLI（`ragents-cli`）暴露纯粹、无业务耦合的声明式 REST + SSE 接口；`RagentsHttpClient` 是基于 `reqwest` 的官方强类型 Rust 客户端封装，自动注入 `Authorization: Bearer <token>`（及可选重试/流解析）。

---

## 1. HTTP 端点与 `RagentsHttpClient` 方法全集

### 1.1 集群单例、节点与模型目录
| HTTP 方法与路径 | `RagentsHttpClient` 方法 | 请求体 / 查询参数 | 响应体 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| `GET /api/v1/cluster` | `get_cluster()` | 无 | `Cluster` | 读取集群四段式 `{ metadata, spec, mut_spec, status }`（凭证脱敏，绝不下发 `api_key`） |
| `PATCH /api/v1/cluster` | `patch_cluster(&PatchClusterRequest)` | `{ metadata?, mut_spec? }`（`system_prompt?`, `auto_discover_models?`, `default_model?`, `models?`, `repositories?`, `extensions?`, `interceptors?`；传 `null` 重置回 `spec`） | `Cluster` | 热更新集群覆盖配置并实时刷新空闲会话提示词、节点模型与扩展同步（禁止 `"agent"` 调用） |
| `GET /api/v1/nodes` | `list_nodes()` | 无 | `Vec<Node>` | 列出全部已注册节点及其能力、负载与实时租约状态 |
| `GET /api/v1/nodes/{node_id}` | `get_node(node_id)` | 无 | `Node`（SDK 自动将 `404` 映射为 `Ok(None)`） | 查询单个节点详情 |
| `PATCH /api/v1/nodes/{node_id}` | `patch_node(node_id, &PatchNodeRequest)` | `{ metadata?, mut_spec? }`（`unschedulable?`, `taints?`, `node_prompt_override?`, `granted_permissions?`, `workspace_permissions?`, `use_cluster_models?`, `default_model?`, `max_concurrent_runners?`, `max_turns?`, `max_tool_calls_per_turn?`, `allowed_workspace_dirs?`, `max_cached_extension_versions?`, `extra_extensions?`, `extension_overrides?`, `extra_interceptors?`, `interceptor_overrides?`, `local_dev_extensions?`） | `Node` | 控制面动态修改节点标签/注解或热更新可变配置并实时推送在线 Daemon |
| `DELETE /api/v1/nodes/{node_id}` | `delete_node(node_id)` | 无 | `{ ok, deleted_node }` | 仅允许删除处于 `not_ready` 且无绑定房间/活跃会话的节点（否则 `409 Conflict`） |
| `POST /api/v1/nodes/{node_id}/extensions/call` | `node_extension_call(node_id, &NodeExtensionCallRequest)` | `{ extension, config, payload }` | `NodeExtensionCallResponse { ok, error?, output }` | 透明经隧道唤醒节点本地 `.wasm` 插件执行 `hook="node.call"` |
| `GET /api/v1/models` | `list_models()` | 无 | `ClusterModelsResponse` | 聚合返回集群级 + 各节点本地可用模型目录 |
| `POST /api/v1/models/refresh` | `refresh_models()` | 无 | `ClusterModelsResponse` | 刷新集群模型目录缓存 |

### 1.2 会话（Session）与上下文管理
| HTTP 方法与路径 | `RagentsHttpClient` 方法 | 请求体 / 查询参数 | 响应体 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| `POST /api/v1/sessions` | `create_session(&CreateSessionRequest)` | `{ session_id?, metadata?, spec, mut_spec, initial_message? }` | `CreateSessionResponse` | 创建 Session；若附带 `initial_message`，在同一事务中入队 `Pending` 并立即触发调度 |
| `GET /api/v1/sessions` | `list_sessions()` | 无 | `Vec<Session>` | 列出全部会话 |
| `GET /api/v1/sessions/{session_id}` | `get_session(session_id)` | 无 | `Session`（SDK 将 `404` 转为 `Ok(None)`） | 查询会话状态与 `effective_config` |
| `PATCH /api/v1/sessions/{session_id}` | `patch_session(session_id, &PatchSessionRequest)` | `{ metadata?, mut_spec? }`（`desired_phase?`, `bound_node_id?`, `system_prompt?`, `model?`, `extensions?`, `permissions?`, `extra_tmp_dirs?`, `tolerations?`） | `Session` | 声明式修改会话元数据或可变配置（人设、模型、权限、容忍度、绑定节点或关闭会话） |
| `GET /api/v1/sessions/{session_id}/context` | `get_session_context` / `get_session_context_with_options(id, mode, include_batches)` | `?mode=full\|view&include_batches=bool` | `SessionContextResponse` | 读取 `effective_items` 与本地 `ItemBatch`；`mode=view` 时用占位符替换大体积图片/工具二进制载荷 |
| `POST /api/v1/sessions/{session_id}/workspace-history` | `query_workspace_session_history(id, &SessionHistoryQueryRequest)` | `{ action, ... }` | `SessionHistoryQueryResponse` | 查询同一工作区内的其他 Session 历史（供透视与历史回溯） |
| `GET /api/v1/sessions/{session_id}/activations` | `list_session_activations(id)` | 无 | `Vec<Activation>` | 列出该会话的历史与当前 `Activation` |

### 1.3 双消息队列与断点续跑（Queue-Driven Execution）
| HTTP 方法与路径 | `RagentsHttpClient` 方法 | 请求体 / 查询参数 | 响应体 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| `GET /api/v1/sessions/{session_id}/queues` | `list_session_queues(id)` | 无 | `SessionQueuesResponse { session_id, realtime, pending }` | 实时查看当前持久化的 `Realtime` + `Pending` 队列内容与 `tool_policy` |
| `POST /api/v1/sessions/{session_id}/queues/{target}` | `enqueue_session_message(id, kind, &EnqueueSessionMessageRequest)` | `target` = `realtime` \| `pending`；Body `{ content, tool_policy, metadata, model_override? }` | `EnqueueSessionMessageResponse` (`201 Created`) | 将消息投递到指定队列；空闲时自动出队并派生 `Activation` 消费至双队全空 |
| `DELETE /api/v1/sessions/{session_id}/queues/{queue_id}` | `withdraw_session_queue_message(id, msg_id)` | 无 | `WithdrawSessionQueueMessageResponse` | 原子撤回尚未消费的排队消息并广播 `SessionQueueUpdated` |
| `POST /api/v1/sessions/{session_id}/resume` | `resume_session(id)` | 无 | `ResumeSessionResponse` (`201 Created`) | 专用于异常中断（`Interrupted` / `Failed`）后无新消息续跑（自动闭合悬挂 `FunctionCallOutput`） |

### 1.4 Activation 控制、权限审批与后台进程运维
| HTTP 方法与路径 | `RagentsHttpClient` 方法 | 请求体 / 查询参数 | 响应体 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| `GET /api/v1/activations/{activation_id}` | `get_activation(id)` | 无 | `Activation` | 查询单次激活状态与挂起审批列表 |
| `PATCH /api/v1/activations/{activation_id}` | `patch_activation` / `cancel_activation` / `respond_permission_with_options` | `{ metadata?, mut_spec? }`（`desired_phase?`, `interaction_responses?`） | `Activation` | 支持修改元数据、取消激活（`desired_phase=cancelled`）或提交 `PermissionResolutionSpec` |
| `GET /api/v1/sessions/{session_id}/processes` | `list_session_processes(id)` | 无 | `ListSessionProcessesResponse` | 实时经隧道查询目标节点 `ProcessManager` 中的活跃/已退出会话级进程列表 |
| `POST /api/v1/sessions/{session_id}/processes/{process_id}/stop` | `stop_session_process(id, pid)` | 无 | `StopSessionProcessResponse` | 手动向节点发送信号终止指定后台进程并同步状态 |

### 1.5 集群扩展目录、仓库与拦截器管理（声明式 SSOT）
| HTTP 方法与路径 | `RagentsHttpClient` 方法 | 请求体 / 查询参数 | 响应体 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| `GET /api/v1/extensions` | `list_public_extensions()` | 无 | `Vec<ClusterExtensionPublicInfo>` | 公开只读扩展目录（不含节点敏感路径、凭据或拦截器配置） |
| `GET /api/v1/cluster/extensions` | `get_cluster_extensions()` | 无 | `ClusterExtensionsSnapshot` | 读取集群完整扩展、仓库与拦截器快照（禁止 `"agent"` 角色调用） |
| `POST /api/v1/cluster/extensions/install` | `install_cluster_extension(&InstallClusterExtensionRequest)` | `{ id, version_req?, wasm_url?, sha256?, enabled?, config?, allowed_dirs?, filter_env? }` | `InstallClusterExtensionResponse` | 从静态仓库解析并锁定 `version + wasm_url + sha256` 写入集群，并向在线节点广播同步 |
| `POST /api/v1/cluster/extensions/upgrade` | `upgrade_cluster_extensions(&UpgradeClusterExtensionRequest)` | `{ id?, allow_major?, to_latest? }` | `UpgradeClusterExtensionResponse` | 按 Go 风格 SemVer 兼容性（或显式跨主版本）升级已安装扩展 |
| `PATCH /api/v1/cluster/extensions/{ext_id}` | `patch_cluster_extension(id, &PatchClusterExtensionRequest)` | `enabled?`, `config?`, `config_patch?`, `allowed_dirs?`, `filter_env?` | `ClusterExtensionSpec` | 修改集群扩展开关、配置（支持 RFC 7396 `config_patch`）及目录/环境变量过滤 |
| `DELETE /api/v1/cluster/extensions/{ext_id}` | `delete_cluster_extension(id)` | 无 | `{ ok, deleted, revision }` | 从集群目录卸载指定扩展并触发节点缓存同步 |
| `GET /api/v1/cluster/extensions/repositories` | `list_extension_repos()` | 无 | `Vec<ExtensionRepoEntry>` | 列出已注册静态扩展仓库（禁止 `"agent"` 角色调用） |
| `POST /api/v1/cluster/extensions/repositories` | `upsert_extension_repo(&UpsertExtensionRepoRequest)` | `{ name, index_url, enabled, allow?, deny? }` | `Vec<ExtensionRepoEntry>` | 新增或更新静态仓库 `index_url` 与包名白/黑名单过滤（`deny` 优先于 `allow`，支持 `*`/`?` 通配符） |
| `POST /api/v1/cluster/extensions/repositories/import-collection` | `import_repo_collection(&ImportRepoCollectionRequest)` | `{ collection_url?, collection?, replace? }` | `Vec<ExtensionRepoEntry>` | 从 L4 `collection.toml` / JSON 批量导入仓库集合 |
| `PATCH /api/v1/cluster/extensions/repositories/{name}` | `rename_extension_repo(old, new)` | `{ new_name }` | `Vec<ExtensionRepoEntry>` | 重命名集群仓库映射名称 |
| `DELETE /api/v1/cluster/extensions/repositories/{name}` | `delete_extension_repo(name)` | 无 | `{ ok, deleted }` | 删除集群扩展仓库 |
| `POST /api/v1/cluster/interceptors` | `upsert_cluster_interceptor(&UpsertClusterInterceptorRequest)` | `{ id, extension_id?, version_req?, wasm_url?, sha256?, webhook_endpoint?, hooks, priority?, ... }` | `ClusterInterceptorSpec` | 声明集群级 `DaemonInterceptor`（WASM / Webhook）并同步节点 |
| `DELETE /api/v1/cluster/interceptors/{ic_id}` | `delete_cluster_interceptor(ic_id)` | 无 | `{ ok, deleted, revision }` | 删除集群级 `DaemonInterceptor` |

> **鉴权角色隔离（`Agent` 只读约束）**：所有节点/集群/Session/Activation **写端点**（含 `PATCH /api/v1/cluster`、`POST /api/v1/models/refresh`、`PATCH`/`DELETE /api/v1/nodes/*`、`POST /api/v1/nodes/*/extensions/call`、`POST`/`PATCH`/`DELETE /api/v1/cluster/*`、`POST`/`PATCH /api/v1/sessions*`、队列入队/撤回、`resume`、`PATCH /api/v1/activations/*`、`stop_session_process` 等）以及敏感快照读取端点（`GET /api/v1/cluster/extensions`、`GET /api/v1/cluster/extensions/repositories`）在检测到调用方 `Principal.roles` 包含 `"agent"` 时一律直接返回 `403 Forbidden`。扩展调优统一由上层管理员/编排器通过 `CreateSession` / `PATCH /api/v1/sessions/{id}` 下发。

---

## 2. 事件拉取与 SSE 实时订阅协议

### 2.1 REST 增量拉取：`GET /api/v1/events`
- **Query 参数 `WatchQuery`**：`session_id?: SessionId`、`after_rv?: u64`（默认 `0`）、`mode?: full | view`（默认 `full`）。
- **返回**：`Vec<SessionEventEnvelope>`，按 `resource_version` 升序排列。

### 2.2 SSE 长连接订阅：`GET /api/v1/watch`
- **Query 参数 `WatchQuery`**：同 `GET /api/v1/events`。
- **工作机制**：
  1. 先从 SQLite 读取 `resource_version > after_rv` 的历史持久事件有序回放（自动记录 `highest_rv` 去重边界）；
  2. 无缝切换至内存 `broadcast::Receiver<SessionEventEnvelope>` 实时流；
  3. 针对 `ModelTextDelta` / `ModelReasoningDelta` 等**瞬态流式增量事件**，不落盘且不受 `highest_rv` 去重拦截，确保毫秒级推送到上游 UI；
  4. 当 `mode=view` 时，实时调用 `ev.apply_view_mode()` 剥离图片 Base64 等重型载荷后再推送。
- **SSE 帧格式**：
  ```text
  id: <resource_version>
  event: <SessionEvent.kind_name()>
  data: <JSON serialized SessionEventEnvelope>
  ```
- **SDK 封装**：`RagentsHttpClient::watch_events` / `watch_events_with_mode` 返回 `mpsc::Receiver<Result<SessionEventEnvelope, ClientError>>`，内置增量行缓冲解析器并自动保留断点重连所需元数据。
