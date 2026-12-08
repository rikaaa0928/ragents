# ragents

**`ragents`** 是一个受 Kubernetes 声明式控制面启发的 **跨机器、跨平台 AI Agent 集群管理与安全执行基座**。

核心特性：
- **声明式控制面与双模调度**：支持 `Pinned`（固定节点 + 工作目录，绝不漂移）与 `Floating`（集群自动选路 + 断线故障跨机切换）调度，以及基于 `lease_epoch` 的防脑裂租约机制。
- **双消息队列驱动执行**：提供 `Realtime`（运行中 Turn 间隙实时注入并动态刷新可用工具）与 `Pending`（按序独立开启 `Activation`）双队列，以及 `resume` 断点续跑。
- **凭证本地隔离与三层沙箱**：模型 `base_url` / `api_key` 由节点守护进程本地保管或通过安全隧道按需下发；内置 WASI 0.2（`wasm32-wasip2`）运行时与 macOS Seatbelt / Linux `bwrap` OS 内核级命令沙箱。
- **可插拔 WASM 工具与带外节点调用**：内置 `shell`、`file_editor`、`image_viewer`、`agents_md`、`skills`、`compaction`、`session_history`、`permissions`、`authn` 扩展，并支持通过 `NodeExtensionCall` 按需唤醒节点插件。

---

## 1. 构建与准备

前置要求：Rust 工具链与 `wasm32-wasip2` 目标（`rustup target add wasm32-wasip2`）；Linux 节点沙箱需安装 `bubblewrap`（`bwrap`）。

```bash
# 1. 编译内置 WASM 工具扩展
./scripts/build-extensions.sh

# 2. 编译 ragents CLI/服务端二进制与子进程执行器 worker
cargo build --release -p ragents-cli -p ragents-core
```

配置模型环境变量（或通过 `--daemon-config daemon.toml` / `apiserver` 配置提供，详见 [配置指南](./docs/CONFIGURATION_GUIDE.zh-CN.md)）：

```bash
export RAGENTS_BASE_URL="https://your-openresponses-endpoint.example.com/v1"
export RAGENTS_API_KEY="sk-your-api-key"
export RAGENTS_MODEL="gemini-3.8-flash"
export RAGENTS_AUTH_TOKEN="your-cluster-bearer-token"
```

---

## 2. 快速使用

### 2.1 单机 All-in-One 模式（`ragents up`）

在单进程内同时拉起 `apiserver` 与本地 `daemon`，适合本地体验或单机任务：

```bash
./target/release/ragents up \
  --bind 127.0.0.1:8080 \
  --db .ragents/control.sqlite3 \
  --daemon-config /path/to/daemon.toml
```

### 2.2 分布式集群部署

```bash
# 1. 启动控制面 ragents-apiserver
RAGENTS_AUTH_TOKEN="your-cluster-bearer-token" \
./target/release/ragents apiserver \
  --bind 0.0.0.0:8080 \
  --db /var/lib/ragents/apiserver.sqlite3 \
  --lease-ttl-ms 30000

# 2. 在各计算节点启动 ragents-daemon
RAGENTS_AUTH_TOKEN="your-cluster-bearer-token" \
./target/release/ragents daemon --config /etc/ragents/daemon.toml
```

### 2.3 常用 CLI 操作

```bash
# 查看集群节点与模型目录
ragents --server http://127.0.0.1:8080 node list
ragents --server http://127.0.0.1:8080 model list
ragents --server http://127.0.0.1:8080 model refresh

# Pinned 模式：固定节点与工作目录执行（扩展名自动从节点 extensions_dir 解析）
ragents run \
  --node amd-fedora-01 \
  --workdir /path/to/project \
  --model gemini-3.8-flash \
  --extension shell --extension file_editor --extension agents_md \
  "请检查项目结构并运行测试"

# Floating 模式：自动调度到健康节点在临时隔离目录执行
ragents run --floating --model gemini-3.8-flash "分析此问题并给出设计方案"

# 运行中向会话发送实时插话消息
ragents steer <session-id> "请先优先排查 auth 模块"

# 监听 SSE 事件、取消任务或批复权限请求
ragents watch --session <session-id>
ragents cancel <activation-id>
ragents approve <activation-id> <request-id> --decision allow-session
ragents approve <activation-id> <request-id> --decision deny -m "请改用项目相对路径"
```

---

## 3. 文档导航

- **[配置指南 (docs/CONFIGURATION_GUIDE.zh-CN.md)](./docs/CONFIGURATION_GUIDE.zh-CN.md)**：环境变量、`apiserver.toml` / `daemon.toml` 全字段参考、权限策略与多级优先级。
- **[架构与存储设计 (docs/ARCHITECTURE.zh-CN.md)](./docs/ARCHITECTURE.zh-CN.md)**：核心不变量、双模调度与防脑裂机制、SQLite 表结构及后台进程托管/内核沙箱原理。
- **[模块与接口文档 (docs/interfaces/README.md)](./docs/interfaces/README.md)**：`ragents-protocol`、三层扩展接口及跨模块 HTTP / SSE / WebSocket / IPC 接口契约。
- **[开发守则与联调流程 (docs/AGENTS.md)](./docs/AGENTS.md)**：三方贡献者可复制为本仓根目录 `AGENTS.md` 供自己的 Coding Agent 参考（根目录 `/AGENTS.md` 已加入 `.gitignore`，不会误提交）。
