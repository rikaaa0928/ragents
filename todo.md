# ragents TODO

## 扩展系统（后续迭代）

- [x] **支持 `interceptors`（Daemon 节点级拦截器）的 Activation 间热更新与热插拔**
  - **已实现方案**：
    1. 扩展 `ServerToDaemonMessage::Registered`（新增 `extension_revision`）与 `SyncClusterExtensions`（同时下发 `artifacts` 与 `effective_interceptors`），并通过 `ExtensionSyncCoordinator` 在 `ragents-daemon` 侧按单调递增 `revision` 串行合并拉取 `.wasm` 制品后原子重建 `DaemonInterceptorSnapshot`。每个新 `Activation` 在 `handle_dispatch` 阶段等待在先挂起同步完成并原子绑定不可变 `DaemonInterceptorSnapshot`（运行中 `Activation` 跨 Turn 保持绑定快照不变）。
    2. 在 `ragents-core` `ControlPluginRunner` 中引入基于 `.wasm` SHA-256 的内存级 `ComponentLruCache` 与进程共享 `Linker`（并在 `SyncClusterExtensions` 落盘后即时 `prewarm_wasm`），消除每次请求重复读盘、反序列化 `.cwasm` 与构建 `Linker` 的开销。
    3. 通过 `DaemonInterceptorChain::current_snapshot_and_pin` 与 `ExtensionCacheManager::acquire_activation_pins` 联动，将运行中 `Activation` 引用的拦截器 `.wasm` 纳入 RAII 引用计数保护，避免并发 `gc_old_versions` 提前回收。

## RSI（`ragents` + `ragents-rsi`）机制对齐与低成本微调

### 底层机制微调（`ragents`）

- [ ] **`ModelResponseInterceptInput` 与 `PermissionInterceptInput` 补透传 `session_labels`**
  - **现状**：目前仅 `ModelRequestInterceptInput` 携带 `session_labels`，`ModelResponseInterceptInput` 与 `PermissionInterceptInput` 均缺失，导致外层 Level-2 Webhook 必须在 `before_model_request` 靠内存 LRU（`activation_id -> labels`）反查 `after_model_response` 上下文，且首跳即触发 `evaluate_permission` 时无法识别 `rsi.harness_id`。
  - **目标**：在 `ragents-protocol` 的 `ModelResponseInterceptInput` 与 `PermissionInterceptInput` 补充 `session_labels: BTreeMap<String, String>`，并由 `InterceptedModelBackend` 与 `DaemonCoreHost` 透传，实现 Webhook 完全无状态化及候选粒度权限/后处理路由。

- [ ] **消除并行实验节点首次接入前预配置 `NodeSpec` 的 404 摩擦**
  - **进展**：`SyncClusterExtensions` 携带 `effective_interceptors` 在线热重建 `DaemonInterceptorSnapshot` 已完成，平行节点在线 `patch_node` 后可零重启即时挂载 Level-2 拦截器（无需再“先启动 → `patch_node` → 再重启”）。
  - **余项**：刚 `ragents parallel init` 且尚未首次注册的节点在 `apiserver` `nodes` 表中无记录，提前 `PATCH /api/v1/nodes/{id}` 仍会返回 `404`；后续如需在节点首次上线前预先写好 `NodeSpec`，可支持按节点 ID 预配置或 upsert `NodeSpec`。

- [ ] **`validate_session_extension_overrides` 补充识别 `node.local_dev_extensions`**
  - **现状**：`crates/ragents-protocol/src/resources/extension_registry.rs` 的 `validate_session_extension_overrides` 目前仅检查 `cluster` 与 `node.extra_extensions`，未将 `node.local_dev_extensions` 纳入合法 ID 集合。
  - **目标**：校验时同步放行目标节点 `NodeSpec.local_dev_extensions` 中声明的 `local:<name>`，从而打通“节点侧挂 `local:` 热调试扩展 + `Floating` 实验会话通过 `SessionExtensionOverride` 按需开关/调参”的组合。

### 外层客户端对齐（`ragents-rsi`）

- [ ] **对齐 `ragents-rsi` 至集中式扩展协议（`SessionExtensionOverride` 与 `NodeSpec` 管理）**
  - **现状**：`ragents-rsi` 中 `models.py` / `bundle.py` 的 `ExtensionSpec` 仍使用旧结构 `{ name, path, enabled, config, allowed_dirs, filter_env }`，与最新 `apiserver` 的 `SessionExtensionOverride { id, enabled?, config_patch? }` 不兼容；且 `client.py` / `eval_runner.py` 尚未接入节点级扩展管理。
  - **目标**：
    1. 将 `HarnessBundle.extensions` 对齐为 `SessionExtensionOverride { id, enabled?, config_patch? }`；
    2. 在 `client.py` / `eval_runner.py` 增加按 `node_selector` 定位实验并行节点 `node_id` 并调用 `PATCH /api/v1/nodes/{id}` 同步节点级 `extra_extensions` / `extra_interceptors` / `extension_overrides` / `local_dev_extensions` 的能力，并适配 `SessionSpec.local_dev_extensions` 仅限 `Pinned` 的校验。
