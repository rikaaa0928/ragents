# 02 · `ragents-apiserver` 控制面扩展接口设计

- **对应源码**：
  - 实现与挂载：`crates/ragents-apiserver/src/extensions.rs`、`crates/ragents-apiserver/src/server/mod.rs`
  - 协议契约：`crates/ragents-protocol/src/extensions.rs`
- **设计定位**：`ragents-apiserver` 故意放弃重型 CRD 与动态 Admission Webhook 链，仅保留轻量、显式的 Rust Trait 扩展点，并通过 `ragents-protocol` 预留标准鉴权/准入/调度契约结构供将来横向拓展。当前运行态零 Wasmtime、零 `reqwest` 依赖。

---

## 1. 当前运行时已挂载扩展接口：`AuthnPlugin`

### 1.1 Trait 签名与挂载方式
```rust
#[async_trait]
pub trait AuthnPlugin: Send + Sync {
    fn id(&self) -> &str;

    fn scopes(&self) -> &[AuthScope] {
        &[AuthScope::ClientHttp, AuthScope::DaemonTunnel]
    }

    async fn authenticate(&self, req: &AuthnRequest) -> Result<AuthnResponse, String>;
}
```
在构建 `ApiServerState` 时通过 `ApiServerExtensions::add_authn(plugin)` 注册进入有序鉴权链，并通过 `state.extensions.authenticate(scope, method, path, &headers)` 在每个 HTTP Handler（客户端路由走 `AuthScope::ClientHttp`，节点专用路由 `/api/v1/daemon/sessions/{session_id}/context` 走 `AuthScope::DaemonTunnel`）与 `/api/v1/daemon/tunnel` WebSocket 升级入口执行拦截。

### 1.2 请求与响应契约
- **请求上下文 `AuthnRequest`**：
  - `scope: AuthScope`：`client_http`（外部 REST / SSE 客户端请求）或 `daemon_tunnel`（节点专用身份：`GET /api/v1/daemon/tunnel` WebSocket 隧道连接及 `GET /api/v1/daemon/sessions/{session_id}/context` 压缩上下文拉取）
  - `method: String`、`path: String`
  - `headers: BTreeMap<String, String>`（HTTP 请求头大小写保留拷贝）
- **决策结果 `AuthnResponse`**（`#[serde(tag = "status", rename_all = "snake_case")]`）：
  - `Authenticated { principal: Principal }`：立即终止鉴权链并放行，向下游传递 `Principal { kind, subject, tenant_id, roles, claims }`
  - `Unauthenticated { message: String }`：立即拒绝并返回 HTTP `401 Unauthorized`
  - `Abstain`：弃权，交由链中下一个 `AuthnPlugin` 裁决；若全链弃权且链非空则拒绝，若链为空（无鉴权配置）则放行

### 1.3 内置实现：`StaticTokenAuthnPlugin`
- 从 `Authorization: Bearer <token>` 或 `X-Ragents-Token: <token>` 提取凭据。
- 使用恒定时间比较 `constant_time_eq_bytes` 防御计时侧信道攻击。
- 根据 `AuthScope` 分别签发 `PrincipalKind::DaemonNode` 或 `PrincipalKind::ClientUser`（角色 `["admin"]`）。

---

## 2. 协议层预留的控制面扩展契约（`ragents-protocol/src/extensions.rs`）

为保持控制面契约的完整可演进性，`ragents-protocol` 定义了通用驱动信封与三类控制面扩展的数据结构：

### 2.1 通用驱动配置与 JSON 信封
```rust
#[serde(tag = "driver", rename_all = "snake_case")]
pub enum ExtensionDriverConfig {
    Wasm { path: PathBuf, allowed_dirs: Vec<PathBuf> },
    Webhook { endpoint: String }, // 支持 http://, https://, unix:///path.sock
}

pub struct ControlHookInvocation {
    pub hook_name: String,
    pub plugin_config: serde_json::Value,
    pub payload: serde_json::Value,
}

pub struct ControlHookResult {
    pub ok: bool,
    pub output: serde_json::Value,
    pub error: Option<String>,
}
```
配合 `ExtensionFailPolicy`（默认 `fail_closed` 失败拒绝 / `fail_open` 失败放行）控制异常容错语义。

### 2.2 授权（Authz）契约
- **输入 `AuthzRequest`**：`principal`、`verb: ResourceVerb`（`create | get | list | patch | watch | connect_tunnel`）、`resource: ResourceKind`（`node | session | activation | event_stream | daemon_tunnel`）、`resource_id`、`resource_labels`。
- **输出 `AuthzResponse`**：`Allow { enforced_label_selector }`（支持按租户标签透明过滤查询）或 `Deny { reason }`。

### 2.3 准入控制（Admission）契约
- **输入 `AdmissionRequest`**：`phase: AdmissionPhase`（`mutating | validating`）、`principal`、`operation: AdmissionOperation`（`create_session | patch_session | create_activation | patch_activation | push_realtime_message | register_node`）、`payload: Value`。
- **输出 `AdmissionResponse`**：`Allowed { mutated_payload? }` 或 `Denied { code, message }`（默认 HTTP `403`）。

### 2.4 调度打分扩展（Scheduler Extender）契约
- **输入 `ScheduleExtenderRequest`**：`session: Session`、`candidate_nodes: Vec<Node>`。
- **输出 `ScheduleExtenderResponse`**：`prioritized_nodes: Vec<ScoredNode>`（`{ node_id, score: i64 }`）。

---

## 3. 集群模型目录同步接口（Provider 配置扩展）

`api-server` 通过 `ClusterModelCatalog`（`crates/ragents-apiserver/src/models.rs`）对外提供模型目录聚合能力（环境变量 `RAGENTS_BASE_URL` / `RAGENTS_API_KEY` / `RAGENTS_MODEL` 或集群配置文件），并向外暴露两个控制面端点：
- `GET /api/v1/models`：返回当前 `ClusterModelsResponse`（合并节点本地模型 + 集群默认模型）。
- `POST /api/v1/models/refresh`：向后端 OpenResponses `/v1/models` 端点实时拉取并刷新目录缓存。

> 敏感凭证（`base_url`、`api_key`）**永不**通过 REST HTTP 暴露给客户端，仅经由已认证的 `DaemonTunnel` 定向按需下发给节点守护进程。
