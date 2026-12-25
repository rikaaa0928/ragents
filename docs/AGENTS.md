# AGENTS.md — 开发守则与工程流程

本文件为整个工作区（`ragents` + `ragents-chat`）的**唯一开发守则与工程流程文档**。各模块接口契约见 `ragents/docs/interfaces/` 与 `ragents-chat/docs/interfaces/`。

---

## 1. 核心架构与开发守则

1. **严禁向前兼容代码（No Backward Compatibility）**
   - 严禁编写任何增量迁移（`ALTER TABLE`）、数据回填 SQL、`#[serde(alias = "...")]` 或前后端旧字段回退推断逻辑。
   - 数据表或协议变更时直接修改主 DDL 与结构体定义，测试库不兼容时直接清理重建。
2. **极简控制面与 `ragents` 核心零业务耦合**
   - `ragents-apiserver` 仅对固定闭合核心原语（`Cluster`、`Node`、`Session`、`SessionQueue`、`Activation`、`ItemBatch`、`SessionEvent`）做 SSOT，不引入 CRD/Admission，不依赖 `ragents-core`/Wasmtime，不转发 LLM 流式原始大载荷或任何二进制文件。
   - 严禁在 `ragents` 核心层（`protocol` / `apiserver` / `daemon` / `core`）硬编码聊天室、文件管理、特定模型内置工具名（如 `"web_search"`）或“禁言”等业务概念；业务限制统一通过 `QueueToolPolicy` 表达，业务数据直连由 `.wasm` 插件通过 `wasi:http` 旁路请求上层服务（如 `ragents-chat`）。
3. **四段式资源模型、`snake_case` 规范、两层 SSOT、声明式扩展仓库与双队列执行语义**
   - 核心长生命周期资源（`Cluster`、`Node`、`Session`、`Activation`）统一使用 `snake_case` 命名的四段式结构 `{ metadata, spec, mut_spec, status }`（高频 Append-Only 原语 `SessionQueueMessage`、`ItemBatch`、`SessionEventEnvelope` 保持轻量扁平不可变结构）：
     - `metadata`（`ObjectMeta`）：除 `labels` 与 `annotations` 对外可通过 `PATCH` 编辑外，`id` / `generation` / `resource_version` / `created_at` / `updated_at` 对外不可编辑。
     - `spec`：对外不可编辑；创建时确定（`SessionSpec`、`ActivationSpec`）或由启动/重连同步刷新（`ClusterSpec` 同步 `apiserver.toml`/环境变量、`NodeSpec` 同步 `daemon.toml` 本地非涉密配置）。
     - `mut_spec`：对外唯一可 `PATCH` 编辑且支持热更新；其中 `ClusterMutSpec` 覆盖集群提示词/模型/扩展目录，`NodeMutSpec` 按需覆盖或合并 `NodeSpec` 并通过隧道实时推送在线 Daemon；`CreateSessionRequest` 拆分为 `{ session_id?, metadata?, spec, mut_spec, initial_message? }`。
     - `status`：对外不可编辑，包含运行态观测指标与内部多个不可变/可变配置（如 `spec` + `mut_spec`）合并后的最终生效版本（调度器与执行器均以最终合并结果为准）。
   - 集群/节点/会话级提示词、权限策略、4 层静态扩展仓库目录、三层合并覆盖（Cluster $\rightarrow$ Node $\rightarrow$ Session `SessionExtensionOverride { id, enabled?, config_patch? }`）及队列消息 `QueueToolPolicy` 以 `api-server` 为唯一事实源；节点凭据与本地内容寻址缓存 `extensions_dir/blobs/<sha256>.wasm` 由 `agent-daemon` 独享不上传；带 `"agent"` 角色的调用方禁止调用任何集群/节点/Session 写接口（直接返回 `403`）。
   - `Realtime` 实时队列在运行中 `Turn` 间隙批量排空并当场刷新工具集；`Pending` 等待队列按 FIFO 逐条出队开启独立 `Activation`，**绝不跨 `Activation` 继承工具配置**；`resume` 专用于中断/失败后无新消息续跑（禁止注入伪造用户文本）。
4. **四段式提示词、三层目录沙箱与收窄 WASM 钩子**
   - `PromptParts` 确定性顺序：`1. system_prompt` $\rightarrow$ `2. node_prompt` $\rightarrow$ `3. client_prompt` $\rightarrow$ `4. extension_prompts`（`agents_md` 居首），`agent.prepare` 后经 `ReportPreparedConfig` 实时回写。
   - 默认路径白名单仅放行 `workspace_root`（`.`）、`extra_tmp_dirs`（房间共享目录）与 `session_tmp_dir`（`$TMPDIR`），**不默认放行全局 `/tmp`**；`file_read` / `file_write` / `command_work_dir` / `http_hosts` 默认策略为 `ask`；`file_read.deny` 优先级最高；显式 `request-permission` 禁止 `allow_once`。
   - `agent.prepare` 仅允许返回只读追加 `ExtensionPrepareOutput`，严禁覆写上层提示词/模型或篡改历史。
5. **前端与 UI 开发约束（`ragents-chat/web`）**
   - 渲染 GFM Markdown 复用模块级 `STATIC_MARKDOWN_COMPONENTS`，流式增量经 `LiveStreamBufferStore` 管理；输入框 Enter 提交必须检查 `!e.nativeEvent.isComposing && e.keyCode !== 229` 避免误触 IME 选词。
   - 构建产物为单文件 `web/dist/index.html`（由 `chatroom-server` `include_str!` 打包），**严禁覆写源码 `web/index.html`**。
   - 在 `ragents-chat` 仓执行 `rg` 检索源码时排除 `web/dist/**`。

---

## 2. 仓库与文档索引

- `ragents/`：控制面（`apiserver`）、客户端 SDK（`client`）、节点守护进程（`daemon`）、沙箱执行内核（`core`）、内置 WASM 扩展与 CLI。
  - 架构与存储设计：`ragents/docs/ARCHITECTURE.zh-CN.md`
  - 部署与配置指南：`ragents/docs/CONFIGURATION_GUIDE.zh-CN.md`
  - 模块与交互接口：`ragents/docs/interfaces/README.md`
- `ragents-chat/`：领域 SSOT Server（`chatroom-server`）、`extensions/{chatroom,browser,browser_interceptor}` WASM 插件、Chrome 扩展（`chrome-extension/`）与 React 19 Web UI（`web/`）。
  - 领域状态机与调优记录：`ragents-chat/docs/DESIGN.zh-CN.md`
  - 应用层接口：`ragents-chat/docs/interfaces/README.md`

---

## 3. 本地开发、联调与发布流程

### 3.1 `ragents` 编译与检查
```bash
cd ragents
./scripts/build-extensions.sh          # 编译内置 wasm32-wasip2 扩展（可选传逗号分隔子集）
cargo test --workspace                 # 运行全仓单元测试与集成测试
cargo fmt --all -- --check
```
*(注：部分历史分支存在 `ragents-apiserver/src/store/realtime.rs` 与 `ragents-chat/crates/chatroom-server/src/coordinator.rs` 的既有 `single_match` clippy 提示，执行 `-- -D warnings` 时注意区分增量代码与存量告警。)*

### 3.2 `ragents-chat` 本地构建与跨仓联调
```bash
# 1. 前端单文件构建（先做类型检查）
cd ragents-chat/web && npx tsc --noEmit && pnpm run build && cd ..

# 2. 构建 chatroom / browser / browser_interceptor WASM
./scripts/build-chatroom-wasm.sh

# 3. 运行后端测试（若同时修改了本地 ../ragents 尚未推 GitHub main，通过 Cargo patch 联调）
cargo test -p chatroom-server \
  --config 'patch."https://github.com/rikaaa0928/ragents.git".ragents-protocol.path="../ragents/crates/ragents-protocol"' \
  --config 'patch."https://github.com/rikaaa0928/ragents.git".ragents-client.path="../ragents/crates/ragents-client"' \
  --config 'patch."https://github.com/rikaaa0928/ragents.git".ragents-apiserver.path="../ragents/crates/ragents-apiserver"' \
  --config 'patch."https://github.com/rikaaa0928/ragents.git".ragents-daemon.path="../ragents/crates/ragents-daemon"' \
  --config 'patch."https://github.com/rikaaa0928/ragents.git".ragents-core.path="../ragents/crates/ragents-core"'
```

### 3.3 版本发布与上线纪律
- `ragents` 通过推送 `v*.*.*` Tag 触发 `.github/workflows/release.yml` 构建多平台静态 `musl` / macOS 二进制，通过 `ext/*-v*.*.*` 触发 `.github/workflows/ext-publish.yml` 将 `.wasm` 二进制上传至 GitHub Release 并同步更新 `gh-pages` 静态仓库元数据；`ragents-chat` 通过 `v*.*.*` 构建多平台二进制与 `index.html` / bundle，通过 `ext/*-v*.*.*` 独立发布扩展 Release 与 `gh-pages` 元数据。若修改了 `ragents` 且需要 `ragents-chat` 引用新协议，必须**先推送 `ragents` 至 `main` 并打 Tag，再更新/构建 `ragents-chat`**（确保 CI 拉取到最新远端代码）。
- 在部署重启线上服务或 `ragents-daemon` 前，必须先检查集群活跃会话/Runner 数（`active_runners == 0`），避免打断正在运行的 Agent 任务；下载 GitHub Release 产物后须校验 `.sha256`。
