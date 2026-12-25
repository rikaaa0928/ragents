# 03 · `ragents-daemon` 节点宿主扩展接口设计

- **对应源码**：
  - 拦截器机制：`crates/ragents-daemon/src/interceptors.rs`、`crates/ragents-daemon/src/config.rs`
  - 无状态节点调用：`crates/ragents-daemon/src/daemon/mod.rs`（`execute_node_extension_call`）
  - 协议契约：`crates/ragents-protocol/src/extensions.rs`
- **设计定位**：`ragents-daemon` 面向节点运维者与上层业务平台提供两类扩展能力：
  1. **执行期拦截器（`DaemonInterceptor`）**：拦截大模型请求/响应与实时权限审批裁决；
  2. **带外无状态节点调用（`NodeExtensionCall` / `node.call`）**：在没有激活 Session 时按需唤醒节点本地 `.wasm` 插件执行宿主机周边任务（如文件穿透、目录浏览）。

---

## 1. 拦截器扩展接口：`DaemonInterceptor`

### 1.1 原生 Rust Trait 签名
```rust
#[async_trait]
pub trait DaemonInterceptor: Send + Sync {
    fn id(&self) -> &str;
    fn priority(&self) -> i32 { 100 }
    fn fail_policy(&self) -> ExtensionFailPolicy { ExtensionFailPolicy::FailClosed }

    async fn before_model_request(
        &self,
        _input: &ModelRequestInterceptInput,
    ) -> Result<ModelRequestInterceptOutcome, String>;

    async fn after_model_response(
        &self,
        _input: &ModelResponseInterceptInput,
    ) -> Result<ModelResponseInterceptOutcome, String>;

    async fn evaluate_permission(
        &self,
        _input: &PermissionInterceptInput,
    ) -> Result<PermissionInterceptOutcome, String>;
}
```
所有注册拦截器按 `priority` 升序编排为 `DaemonInterceptorChain`，并在每次 `Activation` 启动时通过 `current_snapshot_and_pin` 冻结为不可变 `DaemonInterceptorSnapshot`（运行期间不受后续集群/节点热更新影响，同时为其引用到的拦截器 `.wasm` 持有一份 `ActivationExtensionGuard` GC 锁）：
- **模型请求链（`before_model_request`）**：拦截 `ragents-core` 发往 `ModelBackend` 的每次请求（包装在 `InterceptedModelBackend` 内），先到 `RespondImmediate` 或 `Reject` 则短路终止后续链与真实模型请求。
- **模型响应链（`after_model_response`）**：模型返回 `ResponseResource` 后依次流经链中拦截器，允许审计或改写响应，若触发 `Reject` 则直接中止本轮模型调用。
- **权限裁决链（`evaluate_permission`）**：位于本地策略校验与人工审批之前。首个返回非 `Abstain`（`Allow` / `Deny` / `Ask`）的拦截器直接截断后续评估。

### 1.2 声明式驱动：`ConfiguredDaemonInterceptor`
运维人员可在 `apiserver.toml` `[extensions.interceptors]`（或集群/节点 API）中集中声明拦截器（`ClusterInterceptorSpec` / `ResolvedInterceptorSpec`，不再配置在 `daemon.toml`），`ragents-daemon` 在启动/重连 `RegisterNode` 与运行期 `SyncClusterExtensions` 时自动拉取并校验 `.wasm` 制品、预热内存 `ComponentLruCache`，并动态重建 `DaemonInterceptorChain` 供后续新 `Activation` 绑定不可变快照，通过共享的 `ControlPluginRunner`（`crates/ragents-core/src/control_plugin.rs`）支持两种运行时驱动：
- **`driver = "wasm"`**：加载 Wasmtime Component（`.wasm` / `.cwasm`），传入 `ControlHookInvocation { hook_name, plugin_config, payload }`，支持直接返回 `ControlHookResult` 或标准 `ragent-extension` `{ "action": "continue", "payload": ... }`。
- **`driver = "webhook"`**：支持 `http://`、`https://`（HTTP POST JSON）以及 `unix://` / `unix:`（UDS 单行 NDJSON 请求/响应）。

超时时间由 `timeout_ms`（默认 `2000` ms）控制，故障降级由 `fail_policy`（`fail_closed` | `fail_open`）决定。

### 1.3 三类 Hook 负载与结果契约

#### A. `before_model_request`
- **输入 `ModelRequestInterceptInput`**：`node_id`、`session_id`、`activation_id`、`turn_id?`、`session_labels`、`endpoint: InterceptEndpointView`（脱敏视角：仅含 `model_id`、`base_url`、`extra_headers`，**绝不暴露原始 `api_key`**）、`request_body: Value`（OpenResponses `CreateResponseBody` JSON，允许修改标准参数与供应商私有参数）。
- **输出 `ModelRequestInterceptOutcome`**（tagged `"action"`）：
  - `continue { request_body?, override_base_url?, upsert_headers, override_api_key? }`
  - `respond_immediate { response: ResponseResource }`（短路返回缓存/Mock 响应，同时可生成合成流式 delta）
  - `reject { reason }`

#### B. `after_model_response`
- **输入 `ModelResponseInterceptInput`**：`node_id`、`session_id`、`activation_id`、`turn_id?`、`session_labels`、`model_id`、`duration_ms`、`response: ResponseResource`。
- **输出 `ModelResponseInterceptOutcome`**（tagged `"action"`）：
  - `continue { response?: ResponseResource }`
  - `reject { reason }`

#### C. `evaluate_permission`
- **输入 `PermissionInterceptInput`**：`node_id`、`session_id`、`activation_id`、`session_labels`、`extension_id?`、`capability: CapabilityRequest`、`original_path?`、`reason?`、`workspace_root`。
- **输出 `PermissionInterceptOutcome`**（tagged `"decision"`）：
  - `abstain`（交还标准策略层评估）
  - `allow { override_path? }`
  - `deny { reason }`
  - `ask { suggested_path? }`（强制弹出人工确认）

---

## 2. 会话扩展挂载解析（`EffectiveExtensionSpec` → `ExtensionSpec`）

`ragents-api-server` 在 `DispatchActivation` 时将三层配置（Cluster → Node → Session/Agent）合并为 `Vec<EffectiveExtensionSpec>`（携带锁定 `version`、`wasm_url`/`mirrors`、`sha256`、合并后的 `config`/`allowed_dirs`/`filter_env` 以及 `local:<ext>` 热调试路径）；`ragents-daemon` 的 `ExtensionCacheManager` 负责本地落盘解析与激活期保护：
- **本地内容寻址缓存**：从 `wasm_url`/`mirrors` 下载并校验 `sha256`，写入 `<extensions_dir>/blobs/<sha256>.wasm`；每次激活通过 `ActivationExtensionGuard` 锁定活跃版本防止并发 GC 驱逐，保留激活/期望版本及每 ID 最多 `max_cached_extension_versions`（默认 `3`）个历史版本。
- **本地热调试（`local:<ext>`）**：仅允许挂在节点层 `NodeMutSpec.local_dev_extensions` 中声明本地构建目录，跳过 `sha256` 与全局缓存直连加载；`Session` 层无法添加新扩展路径，但可通过 `SessionExtensionOverride` 开关或覆盖节点 `local:<ext>` 的 `config_patch`。
- **环境变量隔离（`filter_env`）**：收集已启用扩展声明的 `filter_env` 精确变量名与 `*` 通配模式，在启动 `ragents-core-worker` 及子进程前从环境剥离。

---

## 3. 无状态节点按需扩展接口：`NodeExtensionCall`（`hook = "node.call"`）

当上层业务服务需要访问节点资源但不存在运行中的 `Activation` 时，可通过控制面隧道向目标节点下发 `NodeExtensionCallRequest`：

```rust
pub struct NodeExtensionCallRequest {
    pub extension: String,          // 规范扩展 ID（如 "chatroom:chatroom"），经 ExtensionCacheManager::resolve_node_extension_wasm 解析
    pub config: serde_json::Value,  // 初始化配置及目录控制键
    pub payload: serde_json::Value, // 透传给 hook="node.call" 的业务载荷
}
```

### 3.1 `ragents-daemon` 宿主安全约束与目录注入
`execute_node_extension_call` 严格执行以下隔离动作后才实例化 `.wasm` 组件：
1. **目录白名单校验**：仅预打开（Preopen）节点 `effective_allowed_workspace_dirs()`、`temp_root_dir` 与系统临时目录。
2. **受控扩展字段**（从 `req.config` 识别）：
   - `preopen_dirs: string[]`：若通过 `config.validate_workspace_path` 校验且节点允许，则追加挂载至 WASI Preopen 目录；若同时传 `create_preopen_dirs: true`，则会尝试自动建目录。
   - `primary_root: string`：指定 WASI 内 `.` 根目录映射（同样必须通过 `validate_workspace_path` 校验）。
3. **宿主事实补充注入**：在调用 `lifecycle.initialize(init_cfg)` 前，自动向 `init_cfg` 注入 `node_allowed_workspace_dirs` 与 `node_temp_root_dir`。
4. **单次短生命周期执行**：调用 `lifecycle.invoke({ hook: "node.call", protocol_version: 1, invocation_id: 1, iteration: None, payload })`，完成后立即调用 `lifecycle.shutdown()` 并销毁沙箱实例。
5. **结果提取**：若返回 `{ "action": "reject", "reason": "..." }` 则转为 `NodeExtensionCallResponse { ok: false, error: Some(reason) }`；否则提取 `.payload`（或整包 JSON）返回 `{ ok: true, output }`。
