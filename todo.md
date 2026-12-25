# ragents TODO

## 扩展系统（后续迭代）

- [ ] **支持 `interceptors`（Daemon 节点级拦截器）的 Activation 间热更新与热插拔**
  - **当前约定**：第一版 `interceptors`（`before_model_request` / `after_model_response` / `evaluate_permission`）已统一收口至 `api-server` 集中管理与版本锁定，但仅在 `ragents-daemon` 启动 / `RegisterNode` 时拉取制品并一次性构建 `DaemonInterceptorChain`；运行期修改拦截器配置或版本需重启对应 `daemon`。
  - **后续目标**：
    1. 在 `DispatchActivation` 下发当次生效的 `effective_interceptors`（含锁定 `sha256`），或结合 `SyncClusterExtensions` 动态重建快照，为每个新 `Activation` 独立绑定最新 `Arc<DaemonInterceptorChain>`（运行中 `Activation` 保持快照不变）。
    2. 为 `ControlPluginRunner` 增加基于 `sha256` 的 Wasmtime `Component` 预编译 LRU 缓存，消除热更新架构下每次模型请求重复 JIT 编译 WASM 的开销。
    3. 与 `ExtensionCacheManager` 活跃引用计数联动，确保仍在被运行中 `Activation` 引用的拦截器 `.wasm` 不会被 LRU GC 提前清理。

## RSI（`ragents` + `ragents-rsi`）机制对齐与低成本微调

### 底层机制微调（`ragents`）

- [ ] **`ModelResponseInterceptInput` 与 `PermissionInterceptInput` 补透传 `session_labels`**
  - **现状**：目前仅 `ModelRequestInterceptInput` 携带 `session_labels`，`ModelResponseInterceptInput` 与 `PermissionInterceptInput` 均缺失，导致外层 Level-2 Webhook 必须在 `before_model_request` 靠内存 LRU（`activation_id -> labels`）反查 `after_model_response` 上下文，且首跳即触发 `evaluate_permission` 时无法识别 `rsi.harness_id`。
  - **目标**：在 `ragents-protocol` 的 `ModelResponseInterceptInput` 与 `PermissionInterceptInput` 补充 `session_labels: BTreeMap<String, String>`，并由 `InterceptedModelBackend` 与 `DaemonCoreHost` 透传，实现 Webhook 完全无状态化及候选粒度权限/后处理路由。

- [ ] **消除并行实验节点配置 `extra_interceptors` 时的冷启动重启摩擦**
  - **现状**：① 刚 `ragents parallel init` 且尚未首次注册的节点在 `apiserver` `nodes` 表中无记录，提前 `PATCH /api/v1/nodes/{id}` 会返回 `404`；② `effective_interceptors` 仅在 `RegisterNode`（启动/重连）时同步，在线 `patch_node` 修改 `extra_interceptors` / `interceptor_overrides` 后仅推送 `SyncClusterExtensions { revision, artifacts }` 而不重建在线 `DaemonInterceptorChain`，迫使首次接入流程成为“先启动 → `patch_node` → 再重启”。
  - **目标**：与上文拦截器热更新联动，优先支持在线收到 `SyncClusterExtensions`（或专门推送 `ReconcileNodeInterceptors`）时至少对无状态 `Webhook` 及本地已缓存 `Wasm` 拦截器即时重建 `DaemonInterceptorChain`（或支持按节点 ID 预配置 `NodeSpec`），实现平行节点启动后零重启挂载 Level-2 拦截器。

- [ ] **`validate_session_extension_overrides` 补充识别 `node.local_dev_extensions`**
  - **现状**：`crates/ragents-protocol/src/resources/extension_registry.rs` 的 `validate_session_extension_overrides` 目前仅检查 `cluster` 与 `node.extra_extensions`，未将 `node.local_dev_extensions` 纳入合法 ID 集合。
  - **目标**：校验时同步放行目标节点 `NodeSpec.local_dev_extensions` 中声明的 `local:<name>`，从而打通“节点侧挂 `local:` 热调试扩展 + `Floating` 实验会话通过 `SessionExtensionOverride` 按需开关/调参”的组合。

### 外层客户端对齐（`ragents-rsi`）

- [ ] **对齐 `ragents-rsi` 至集中式扩展协议（`SessionExtensionOverride` 与 `NodeSpec` 管理）**
  - **现状**：`ragents-rsi` 中 `models.py` / `bundle.py` 的 `ExtensionSpec` 仍使用旧结构 `{ name, path, enabled, config, allowed_dirs, filter_env }`，与最新 `apiserver` 的 `SessionExtensionOverride { id, enabled?, config_patch? }` 不兼容；且 `client.py` / `eval_runner.py` 尚未接入节点级扩展管理。
  - **目标**：
    1. 将 `HarnessBundle.extensions` 对齐为 `SessionExtensionOverride { id, enabled?, config_patch? }`；
    2. 在 `client.py` / `eval_runner.py` 增加按 `node_selector` 定位实验并行节点 `node_id` 并调用 `PATCH /api/v1/nodes/{id}` 同步节点级 `extra_extensions` / `extra_interceptors` / `extension_overrides` / `local_dev_extensions` 的能力，并适配 `SessionSpec.local_dev_extensions` 仅限 `Pinned` 的校验。
