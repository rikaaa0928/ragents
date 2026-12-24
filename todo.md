# ragents TODO

## 扩展系统（后续迭代）

- [ ] **支持 `interceptors`（Daemon 节点级拦截器）的 Activation 间热更新与热插拔**
  - **当前约定**：第一版 `interceptors`（`before_model_request` / `after_model_response` / `evaluate_permission`）已统一收口至 `api-server` 集中管理与版本锁定，但仅在 `ragents-daemon` 启动 / `RegisterNode` 时拉取制品并一次性构建 `DaemonInterceptorChain`；运行期修改拦截器配置或版本需重启对应 `daemon`。
  - **后续目标**：
    1. 在 `DispatchActivation` 下发当次生效的 `effective_interceptors`（含锁定 `sha256`），或结合 `SyncClusterExtensions` 动态重建快照，为每个新 `Activation` 独立绑定最新 `Arc<DaemonInterceptorChain>`（运行中 `Activation` 保持快照不变）。
    2. 为 `ControlPluginRunner` 增加基于 `sha256` 的 Wasmtime `Component` 预编译 LRU 缓存，消除热更新架构下每次模型请求重复 JIT 编译 WASM 的开销。
    3. 与 `ExtensionCacheManager` 活跃引用计数联动，确保仍在被运行中 `Activation` 引用的拦截器 `.wasm` 不会被 LRU GC 提前清理。
