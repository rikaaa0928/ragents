# ragents TODO

## 扩展系统（后续迭代）

- [x] **支持 `interceptors`（Daemon 节点级拦截器）的 Activation 间热更新与热插拔**
  - **已实现方案**：
    1. 扩展 `ServerToDaemonMessage::Registered`（新增 `extension_revision`）与 `SyncClusterExtensions`（同时下发 `artifacts` 与 `effective_interceptors`），并通过 `ExtensionSyncCoordinator` 在 `ragents-daemon` 侧按单调递增 `revision` 串行合并拉取 `.wasm` 制品后原子重建 `DaemonInterceptorSnapshot`。每个新 `Activation` 在 `handle_dispatch` 阶段等待在先挂起同步完成并原子绑定不可变 `DaemonInterceptorSnapshot`（运行中 `Activation` 跨 Turn 保持绑定快照不变）。
    2. 在 `ragents-core` `ControlPluginRunner` 中引入基于 `.wasm` SHA-256 的内存级 `ComponentLruCache` 与进程共享 `Linker`（并在 `SyncClusterExtensions` 落盘后即时 `prewarm_wasm`），消除每次请求重复读盘、反序列化 `.cwasm` 与构建 `Linker` 的开销。
    3. 通过 `DaemonInterceptorChain::current_snapshot_and_pin` 与 `ExtensionCacheManager::acquire_activation_pins` 联动，将运行中 `Activation` 引用的拦截器 `.wasm` 纳入 RAII 引用计数保护，避免并发 `gc_old_versions` 提前回收。

- [x] **收口 `local_dev_extensions` 仅允许挂在 `NodeMutSpec` 上，并让 `SessionExtensionOverride` 统一覆盖节点 `local:<ext>`**
  - 已移除 `SessionSpec.local_dev_extensions`、`PatchSessionRequest` 中的相关字段与 `ProtocolValidationError::LocalDevRequiresPinnedNode`，确保 `Session` 层严格受限为 `SessionExtensionOverride`（仅开关与 `config_patch`）。
  - 已同步更新 `validate_session_extension_overrides` 与 `merge_extensions_for_activation`，使其识别 `node.mut_spec.local_dev_extensions` 并按顺序应用 `SessionExtensionOverride`。

## 节点配置热更新、四段式资源重构与静态重启边界

- [x] **全量核心长生命周期资源（`Node`、`Session`、`Activation`）统一四段式 `{ metadata, spec, mut_spec, status }` 与两层 SSOT**
  - **已实现方案**：
    1. **`Node` 四段式与两层 SSOT（`spec` 重启刷新基线 + `mut_spec` 控制面热更新 → `status` 合并生效）**：
       - **节点本地 `daemon.toml` → `NodeSpec`**（每次 `RegisterNode` 启动/重连同步全量刷新非涉密配置；涉密凭据 `[models.*]` 与 `auth_token` 仅留本地永不上报）：含 `executor_mode`、`temp_root_dir`、`extensions_dir`、`parallel_enabled`、`labels`、`node_prompt`、`base_permissions`、`base_taints`、`local_models`、`local_default_model`、`use_cluster_models`、`max_concurrent_runners`、`max_turns`、`max_tool_calls_per_turn`、`allowed_workspace_dirs`、`max_cached_extension_versions`。
       - **控制面唯一写入口 `PATCH /api/v1/nodes/{node_id}`（`PatchNodeRequest { metadata?, mut_spec? }`）→ `NodeMutSpec`**：跨 Daemon 重启持久化保留（不会被 `RegisterNode` 覆盖），支持双层可选语义（`Option<Option<T>>`）区分「不改」与「清空回退 `NodeSpec`/集群默认」，同时覆盖 `unschedulable`、`taints`（`NoExecute` 立即驱逐）、`granted_permissions`、`workspace_permissions`、`node_prompt_override`、`use_cluster_models`、`default_model`、`max_concurrent_runners`、`max_turns`、`max_tool_calls_per_turn`、`allowed_workspace_dirs`、`max_cached_extension_versions`、`extra_extensions` / `extension_overrides` / `extra_interceptors` / `interceptor_overrides` / `local_dev_extensions`。
       - **实时下发与安全天花板**：`PATCH /api/v1/nodes/{node_id}` 与集群模型刷新自动触发 `ServerToDaemonMessage::SyncNodeConfig` 实时推送在线 Daemon 刷新 `live_node`、`sync_grants_from_node` 与 `extension_cache.set_max_cached_versions`；Daemon 执行前从合并后的 `node.status` 读取并继续叠加本地 `ParallelSecurityCeiling`（`allowed_workspace_roots`、`enforced_*_deny`、`enforce_deny_on_ask`）兜底保护。
    2. **`Session` / `Activation` 四段式与 `CreateSessionRequest` 拆分**：
       - `CreateSessionRequest` 统一拆分为 `{ session_id?, metadata?, spec, mut_spec, initial_message? }`；`ObjectMeta` 新增 `annotations` 且仅 `labels` / `annotations` 支持 `MetadataPatch`。
       - `SessionMutSpec` 新增 `bound_node_id: Option<NodeId>` 取代原 `"ragents.io/preferred-node"` 标签魔法；`PATCH /api/v1/sessions/{id}` 与 `PATCH /api/v1/activations/{id}` 统一采用 `{ metadata?, mut_spec? }`。
    3. **已跨仓同步与验证**：已同步改造 `ragents`（`protocol` / `apiserver` / `client` / `daemon` / `cli`）、`ragents-chat`（`chatroom-server` + 测试并移除旧 `local_dev_extensions: vec![]` 占位）与 `ragents-rsi`（`bundle.py` / `client.py` / `proposer.py` + `pytest`），并补齐接口与开发文档。

## RSI（`ragents` + `ragents-rsi`）机制对齐与低成本微调

### 底层机制微调（`ragents`）

- [ ] **`ModelResponseInterceptInput` 与 `PermissionInterceptInput` 补透传 `session_labels`**
  - **现状**：目前仅 `ModelRequestInterceptInput` 携带 `session_labels`，`ModelResponseInterceptInput` 与 `PermissionInterceptInput` 均缺失，导致外层 Level-2 Webhook 必须在 `before_model_request` 靠内存 LRU（`activation_id -> labels`）反查 `after_model_response` 上下文，且首跳即触发 `evaluate_permission` 时无法识别 `rsi.harness_id`。
  - **目标**：在 `ragents-protocol` 的 `ModelResponseInterceptInput` 与 `PermissionInterceptInput` 补充 `session_labels: BTreeMap<String, String>`，并由 `InterceptedModelBackend` 与 `DaemonCoreHost` 透传，实现 Webhook 完全无状态化及候选粒度权限/后处理路由。

- [ ] **消除并行实验节点首次接入前预配置 `NodeSpec` 的 404 摩擦**
  - **进展**：`SyncClusterExtensions` 携带 `effective_interceptors` 在线热重建 `DaemonInterceptorSnapshot` 已完成，平行节点在线 `patch_node` 后可零重启即时挂载 Level-2 拦截器（无需再“先启动 → `patch_node` → 再重启”）。
  - **余项**：刚 `ragents parallel init` 且尚未首次注册的节点在 `apiserver` `nodes` 表中无记录，提前 `PATCH /api/v1/nodes/{id}` 仍会返回 `404`；后续如需在节点首次上线前预先写好 `NodeSpec`，可支持按节点 ID 预配置或 upsert `NodeSpec`。

### 外层客户端对齐（`ragents-rsi`）

- [ ] **对齐 `ragents-rsi` 至集中式扩展协议（`SessionExtensionOverride` 与 `NodeSpec` 管理）**
  - **现状**：`ragents-rsi` 中 `models.py` / `bundle.py` 的 `ExtensionSpec` 仍使用旧结构 `{ name, path, enabled, config, allowed_dirs, filter_env }`，与最新 `apiserver` 的 `SessionExtensionOverride { id, enabled?, config_patch? }` 不兼容；且 `client.py` / `eval_runner.py` 尚未接入节点级扩展管理。
  - **目标**：
    1. 将 `HarnessBundle.extensions` 对齐为 `SessionExtensionOverride { id, enabled?, config_patch? }`；
    2. 在 `client.py` / `eval_runner.py` 增加按 `node_selector` 定位实验并行节点 `node_id` 并调用 `PATCH /api/v1/nodes/{id}` 同步节点级 `extra_extensions` / `extra_interceptors` / `extension_overrides` / `local_dev_extensions` 的能力（`local:` 热调试扩展统一随节点配置，不再通过 Session 挂载）。
