# `ragents` 模块与扩展接口总览

本目录按模块与模块间边界拆分整理 **`ragents` 核心平台** 的全部外部/内部接口契约与设计说明，涵盖各模块的**扩展接口**与**模块间交互接口**（每个部分独立成文）。

> **边界约定**：本文档仅描述「**模块自身对外暴露的扩展接口**」及「**模块与模块之间的交互接口**」，不涉及各扩展/插件相互之间的直接调用或组合关系。
>
> 上层多智能体聊天室应用（`ragents-chat`）及其业务扩展接口参见 `../../../ragents-chat/docs/interfaces/README.md`。

---

## 1. 模块依赖与交互拓扑

```text
  上游业务 / CLI (ragents-chat, ragents-cli)
         │
         │ HTTP REST + SSE (/api/v1/*)
         ▼
  ┌──────────────────────────┐        WebSocket 双向控制隧道        ┌──────────────────────────┐
  │     ragents-apiserver    │ ◄──────────────────────────────────► │      ragents-daemon      │
  │  (控制面 SSOT + 调度器)    │     (/api/v1/daemon/tunnel)          │  (节点宿主机守护进程)     │
  │  扩展: AuthnPlugin (+协议 │                                      │  扩展: DaemonInterceptor │
  │  预留 Authz/Admit/Sched) │                                      │       + node.call 唤醒   │
  └──────────────────────────┘                                      └────────────┬─────────────┘
                                                                                 │
                                                                 CoreHost / CoreExecutor
                                                                 (子进程 UDS/TCP JSON-Lines IPC
                                                                  或同进程异步 Trait)
                                                                                 ▼
                                                                    ┌──────────────────────────┐
                                                                    │       ragents-core       │
                                                                    │ (ReAct 内核 + 沙箱 + Wasm)│
                                                                    │  扩展: ragent:extension  │
                                                                    │        @1.0.0 WIT 插件   │
                                                                    └──────────────────────────┘

                  ▲                               ▲                              ▲
                  └───────────────────────────────┴──────────────────────────────┘
                                   ragents-protocol (共享原语 / 资源模型 / 消息契约)
```

---

## 2. 文档目录索引

### 第一部分：共享数据契约
| 文件 | 覆盖范围 | 核心内容 |
| :--- | :--- | :--- |
| [01-protocol-data-contracts.md](./01-protocol-data-contracts.md) | `ragents-protocol` | 核心资源原语（`Node` / `Session` / `SessionQueue` / `Activation` / `ItemBatch` / `SessionEvent`）、5 层权限模型 `PermissionPolicyLayer`、4 层静态扩展仓库与三层合并配置（`CanonicalExtensionId` / `EffectiveExtensionSpec`）、`PromptParts` / `ConfigRevision`、`ManagedProcessInfo` |

### 第二部分：各模块扩展接口
| 文件 | 所属模块 | 扩展机制与接口 |
| :--- | :--- | :--- |
| [02-apiserver-extension-interfaces.md](./02-apiserver-extension-interfaces.md) | `ragents-apiserver` | `AuthnPlugin` Trait（内置 `StaticTokenAuthnPlugin`）、`ControlHookInvocation` / `ControlHookResult` 驱动信封，以及 `Authz` / `Admission` / `ScheduleExtender` 协议契约 |
| [03-daemon-extension-interfaces.md](./03-daemon-extension-interfaces.md) | `ragents-daemon` | `DaemonInterceptor`（`before_model_request` / `after_model_response` / `evaluate_permission`）、`ConfiguredDaemonInterceptor`（WASM / HTTP / UDS Webhook）、`EffectiveExtensionSpec` / `ExtensionCacheManager` 与无状态节点按需调用 `node.call` |
| [04-core-wasm-extension-interface.md](./04-core-wasm-extension-interface.md) | `ragents-core` | `wit/ragent-extension.wit`（`ragent:extension@1.0.0`：`lifecycle` 导出、`host` 导入 `manage-process` / `query-session-history` / `request-permission` / `query-permission-policy`）、10 类 Hook 调度模型与 WASI 0.2 沙箱拦截 |

### 第三部分：模块间交互接口
| 文件 | 交互双方 | 交互协议与核心链路 |
| :--- | :--- | :--- |
| [05-apiserver-client-http-sse.md](./05-apiserver-client-http-sse.md) | `ragents-apiserver` $\leftrightarrow$ `ragents-client`（及上游 HTTP 调用方） | 完整 REST API 路由表、`RagentsHttpClient` 方法映射、双队列（`Realtime` / `Pending`）入队与撤回、`/api/v1/watch` SSE 增量流与 `ContentFetchMode`、节点扩展透传及进程运维接口 |
| [06-apiserver-daemon-tunnel.md](./06-apiserver-daemon-tunnel.md) | `ragents-apiserver` $\leftrightarrow$ `ragents-daemon` | `/api/v1/daemon/tunnel` WebSocket 长连接协议、`DaemonTunnelHandle`、`DaemonToServerMessage` / `ServerToDaemonMessage`、连接级 Fence（`conn_id`）、租约巡检与双向激活对账 |
| [07-daemon-core-host-ipc.md](./07-daemon-core-host-ipc.md) | `ragents-daemon` $\leftrightarrow$ `ragents-core` | `CoreExecutor` / `CoreHost` / `ModelBackend` 抽象接口、`DaemonCoreHost` 权限裁决与策略同步、`SubprocessExecutor` UDS/TCP IPC 协议及密钥隔离模型 |
