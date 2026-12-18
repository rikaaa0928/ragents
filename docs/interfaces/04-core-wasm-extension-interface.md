# 04 · `ragents-core` WASM 扩展接口设计（WIT 与沙箱契约）

- **对应源码**：
  - WIT 接口定义：`wit/ragent-extension.wit`
  - Hook 协议与调度：`crates/ragents-core/src/hooks/{protocol.rs,manager.rs,mod.rs}`
  - Wasmtime 运行时与 WASI 权限钩子：`crates/ragents-core/src/hooks/runtime/{mod.rs,wasi_permissions.rs}`
- **设计定位**：`ragents-core` 采用 **WebAssembly Component Model（`wasm32-wasip2` / WASI 0.2）** 作为唯一内嵌工具与生命周期扩展 ABI。所有扩展运行在 Wasmtime 50 预编译隔离沙箱（`.cwasm` 按 `wasmtime-50-component-v2` + OS/Arch + `.wasm` SHA-256 缓存）及运行时实例池中，并遵循**“只读追加、严禁篡改上层提示词与历史”**的收窄边界。

---

## 1. WIT 接口契约（`ragent:extension@1.0.0`）

```wit
package ragent:extension@1.0.0;

interface host {
    manage-process: func(request-json: string) -> string;
    query-session-history: func(request-json: string) -> string;
    request-permission: func(request-json: string) -> string;
    query-permission-policy: func() -> string;
}

interface lifecycle {
    metadata: func() -> string;
    initialize: func(config: string) -> result<_, string>;
    invoke: func(request: string) -> result<string, string>;
    shutdown: func();
}

world plugin {
    import host;
    export lifecycle;
}
```

### 1.1 `export lifecycle`（插件必须导出的 4 个函数）
1. **`metadata() -> string`**：返回 `ExtensionMetadata` JSON：
   - `id: String`、`version: String`
   - `subscriptions: Vec<HookSubscription>`（每项包含 `{ hook, kind: "transform" | "action" | "observer", priority: i32, failure: "abort" | "ignore" }`）
   - `filter_env: Vec<String>`（需从执行环境剥离的敏感环境变量名或 `*` 通配模式）
2. **`initialize(config: string) -> result<_, string>`**：接收 JSON 配置（若运行时从实例池复用新实例，将在首次 `invoke` 前自动重新补调 `initialize` 恢复状态）。
3. **`invoke(request: string) -> result<string, string>`**：
   - 入参 `HookRequest`：`{ hook, protocol_version: 1, invocation_id, iteration?, payload }`
   - 出参 `HookResult`：`{ action: "continue" | "unchanged" | "reject" | "skip" | "stop", payload?, reason? }`
4. **`shutdown()`**：释放插件内部资源。

### 1.2 `import host`（宿主向 WASM 插件提供的 4 个能力函数）
1. **`manage-process(request-json) -> string`**：接收 `ProcessActionRequest` JSON（`start` / `status` / `logs` / `stop`），经 `CoreHost::manage_process` 代理到节点 `ProcessManager`（受工作区与 OS 沙箱约束），返回 `ProcessActionResponse` JSON。
2. **`query-session-history(request-json) -> string`**：接收 `SessionHistoryQueryRequest`（按同工作区隔离范围查询兄弟/祖先 Session 列表或分页检索上下文 Item），返回 `SessionHistoryQueryResponse` JSON。
3. **`request-permission(request-json) -> string`**：
   - 入参：`{ capability: "file_read" | "file_write" | "command_work_dir", target: string, reason: string }`（仅支持文件系统/工作目录显式预授权；网络访问仅在扩展实际发起 `wasi:http` / `wasi:sockets` 调用时由宿主被动拦截，或通过策略白名单预置）。
   - 自动将相对路径基于 `workspace_root` 标准化，将目录缺失的新写目标归约至最近已存在父目录后，交由 `CoreHost` 策略评估或人工交互审批。
   - 出参：`{ ok, allowed, denied, persisted, granted_target?, reason?, error? }`。
   - **硬约束**：插件显式调用 `request-permission` 时，控制面与 `CoreHost` 禁止使用 `allow_once` 粒度（要求持久到本次 `invoke` 或更高作用域）。
4. **`query-permission-policy() -> string`**：
   - 出参：`{ interactive_filesystem_ask: bool }`。
   - 当配置已将 `file_read` / `file_write` / `command_work_dir` 全部放开（`default = "allow"` 或 `allow = ["*"]` 且无通配拒绝）时，`interactive_filesystem_ask` 为 `false`；`permissions` 扩展在 `agent.prepare` 中检测到 `false` 时返回 `action = "unchanged"`，不再向模型暴露 `request_permission` 工具或 `<permission_guidance>`。

---

## 2. Hook 调度分类与语义收窄

| Hook 常量 | `HookKind` | 触发时机 | 契约与边界约束 |
| :--- | :--- | :--- | :--- |
| `agent.prepare` | `Transform` | Activation 初始化阶段 | **收窄边界**：`payload` 为空 `{}`；插件仅允许返回 `ExtensionPrepareOutput { append_system_prompt?, tools: Vec<ToolEntry> }`。**严禁**读取或覆写 `system_prompt`、`model` 或篡改已有上下文。 |
| `context.project.prepare` | `Transform` | 模型请求构建前 | 支持 `action = "continue"` 返回重写后的 `Vec<Item>` 用于当轮模型请求上下文投影（不修改控制面持久化输入），或 `action = "stop"` 返回 `CompactionPlan` 触发上下文压缩。 |
| `model.response.observe` | `Observer` | Turn 1 锚点注入或模型单轮返回后 | 只读观察模型响应内容、`Usage` 与 `input_item_count`；Turn 1 若存在控制面持久化的 `SessionUsageAnchor`，宿主先以 `seed: true, iteration: 0` 注入最近一次实测用量锚点。 |
| `tool.call.prepare` | `Transform` | 工具执行前 | 接收 `ToolCallRequest { call_id, tool_id, name, arguments, concurrency_safe? }`，允许参数校验、改写或覆写单次调用的 `concurrency_safe` 标记。 |
| `permission.requirements` | `Action` | 工具调用前（可选声明权限需求） | 插件可提前声明本次调用所需的 `CapabilityRequest` 列表，由宿主串行预审批。 |
| `tools.call` | `Action` | 执行具体工具 | 根据 `tool_id` / `name` 路由至拥有该工具的插件；返回 `ToolOutput`（纯文本或 OpenResponses 多模态 `MessageContent`）。 |
| `tool.result.prepare` | `Transform` | 工具执行返回后 | 对工具输出做截断、脱敏或附加元数据包装（如 `view_mode_placeholder`）。 |
| `turn.complete` | `Observer` | 单轮 Turn 提交完成后 | 观察 Turn 结束状态。 |
| `agent.error` | `Observer` | 激活出现异常时 | 接收错误信息。 |
| `agent.shutdown` | `Observer` | Activation 退出清理时 | 在各插件 `lifecycle.shutdown` 前通知。 |

### 2.1 并发工具调度安全标记（`concurrency_safe`）
- `ToolDefinition.concurrency_safe: bool` 默认值为 **`false`**（保守串行）。
- 仅当工具定义与 `tool.call.prepare` 均确认 `concurrency_safe == true` 时，`ragents-core` 才会将连续并发安全工具批处理并行执行（最大并发度 `MAX_CONCURRENT_TOOL_CALLS = 10`）；任何写工具或未声明工具强制串行并在工具调用前完成交互权限串行排队。

---

## 3. WASI 0.2 透明沙箱与权限拦截（`runtime/mod.rs` + `wasi_permissions.rs`）

当 WASM 插件在内部直接访问 WASI 标准能力（未显式调用 `host.request-permission`）时，宿主自动进行透明拦截与合并裁决：
1. **WASI Filesystem（`wasi:filesystem`）**：
   - Preopen 仅映射 `workspace_root`（`.` 及绝对路径）、`extra_tmp_dirs`、`session_tmp_dir`、以及本地真实存在的最近 3 个祖先工作会话临时目录 `ancestor_tmp_dirs`（及运行在有 `CoreHost` 时的受控根视图）。
   - `HostDescriptor` 操作（打开/创建/重命名/读取目录等）实时判定所需 `CapabilityRequest::FileRead` 或 `FileWrite`；单次 `invoke` 内经由 `request-permission` 获批的路径缓存于 `invoke_approved_reads` / `invoke_approved_writes`。
   - **安全不变量**：`file_read.deny` 在策略层、WASI 文件描述符拦截层与 OS 沙箱层均无条件优先级最高。
2. **WASI HTTP & Sockets（`wasi:http` / `wasi:sockets`）**：
   - 出站 HTTP 请求（`HostHttpHooks`）和 Socket 地址连接（`socket_addr_check`）均提取目标协议、Host、端口与方法，构造 `CapabilityRequest::Http` 并触发 `CoreHost::check_permission_with_original_path`。
   - 若被拒绝，真实拒绝原因（含用户附加 `message`）记录到 `wasi_denial_reasons` 并清晰透传回插件与工具结果，防止模型盲目重复重试。
