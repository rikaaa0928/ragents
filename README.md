# ragents

**`ragents`** 是一个受 Kubernetes 声明式控制面启发的 **跨机器、跨平台 AI Agent 集群管理与安全执行基座**。

核心特性：
- **声明式控制面与双模调度**：支持 `Pinned`（固定节点 + 工作目录，绝不漂移）与 `Floating`（集群自动选路 + 断线故障跨机切换）调度，以及基于 `lease_epoch` 的防脑裂租约机制。
- **双消息队列驱动执行**：提供 `Realtime`（运行中 Turn 间隙实时注入并动态刷新可用工具）与 `Pending`（按序独立开启 `Activation`）双队列，以及 `resume` 断点续跑。
- **凭证本地隔离与三层沙箱**：模型 `base_url` / `api_key` 由节点守护进程本地保管或通过安全隧道按需下发；内置 WASI 0.2（`wasm32-wasip2`）运行时与 macOS Seatbelt / Linux `bwrap` OS 内核级命令沙箱。
- **可插拔 WASM 工具与带外节点调用**：内置 `shell`、`file_editor`、`image_viewer`、`agents_md`、`skills`、`compaction`、`session_history`、`permissions`、`authn` 扩展，并支持通过 `NodeExtensionCall` 按需唤醒节点插件。

---

## 1. 快速开始：一键拉取 Release 全扩展启动

无需本地安装 Rust 工具链，通过 [`scripts/up-full.sh`](./scripts/up-full.sh) 即可自动完成以下流程并启动全插件版 `ragents up`：

1. 自动解析目标 GitHub Release（默认 `latest`，可通过 `--version` 指定版本）。
2. 按宿主机或容器目标架构下载预编译二进制（`ragents` + `ragents-core-worker`）并校验 `.sha256` 校验和；内置 WASM 扩展则由 `apiserver` 对接静态扩展仓库（默认 `https://rikaaa0928.github.io/ragents/index.json`，可通过 `--ext-index-url` 覆盖）解析版本后，由 `daemon` 按 SHA-256 从对应扩展 GitHub Release 自动拉取缓存（主版本 Release 不再打包 `ragents-wasm-extensions.tar.gz`）。
3. 自动生成全扩展 `daemon.toml`（默认启用 `shell`、`file_editor`、`image_viewer`、`agents_md`、`skills`、`compaction`、`session_history`、`permissions` 共 8 个运行时扩展；权限默认采用无限制放行模式 `--permission-mode allow`，同时支持按需通过参数收敛为 `ask` / `strict` 及细粒度 `allow`/`deny` 规则）与 `apiserver.toml`（API Key 与集群 Token 仅通过环境变量注入，不落盘写入明文）。
4. 支持在宿主机直接启动（macOS arm64 / Linux x86_64 / Linux aarch64），或通过 `--container` 在 Docker / Podman 容器中自动运行 Linux 静态 `musl` 版本。

### 1.1 宿主机直接启动（Native 模式）

```bash
# 常驻启动（配置 OpenResponses LLM 提供商与默认模型）
./scripts/up-full.sh \
  --base-url "https://api.openai.com/v1" \
  --api-key "$OPENAI_API_KEY" \
  --model "gpt-4.1" \
  --auth-token "your-cluster-bearer-token" \
  --bind 127.0.0.1:8080

# 或直接单次执行一个工作目录任务后退出
./scripts/up-full.sh \
  --base-url "https://api.openai.com/v1" \
  --api-key "$OPENAI_API_KEY" \
  --model "gpt-4.1" \
  --workdir "$PWD" \
  --prompt "检查当前仓库结构并总结核心模块"
```

也可不克隆仓库、直接拉取脚本单文件运行（或先加 `--download-only --print-config` 仅下载校验并预览生成的配置）：

```bash
curl -fsSL https://raw.githubusercontent.com/rikaaa0928/ragents/main/scripts/up-full.sh \
  | bash -s -- \
      --base-url "https://api.openai.com/v1" \
      --api-key "$OPENAI_API_KEY" \
      --model "gpt-4.1"
```

### 1.2 容器环境启动（Docker / Podman 模式）

传入 `--container` 后，脚本会自动探测本地 `docker` / `podman` 及目标架构（如 `linux/amd64` 或 `linux/arm64`），拉取对应的静态 `musl` Release 产物，并在首次运行时缓存构建包含 `ca-certificates`、`bubblewrap`（`bwrap` 内核沙箱）、`git`、`curl`、`ripgrep`、`jq`、`procps` 的轻量运行镜像：

```bash
# 挂载当前项目目录到容器内 /workspace，以全扩展模式启动
./scripts/up-full.sh --container \
  --base-url "https://api.openai.com/v1" \
  --api-key "$OPENAI_API_KEY" \
  --model "gpt-4.1" \
  --workdir "$PWD" \
  --bind 127.0.0.1:8080

# 后台常驻运行，并注入自定义请求头与认证 Token
./scripts/up-full.sh --container -d \
  --container-name ragents-full \
  --base-url "https://your-openresponses-endpoint.example.com/v1" \
  --api-key-env OPENAI_API_KEY \
  --model "gpt-4.1" \
  --extra-header "X-Org=engineering" \
  --auth-token "your-cluster-bearer-token" \
  --workdir "$PWD"
```

容器模式补充说明：
- **访问宿主机本地模型服务**：容器内默认的 `127.0.0.1` 指向容器自身。在 Docker Desktop / Linux Docker 中可通过 `--base-url http://host.docker.internal:8000/v1` 访问宿主机端口；在 Linux 上也可直接传入 `--container-network host`。
- **自定义镜像 / 离线或受限环境**：可通过 `--container-image ubuntu:24.04 --no-container-prep` 直接复用已有镜像；若宿主机内核/安全策略限制 `SYS_ADMIN`，可传入 `--container-sandbox-caps false`（`ragents-core` 会自动回退为会话私有 `$TMPDIR` 隔离）。
- **宿主机 Skills 挂载**：容器模式下默认不隐式挂载宿主 `$HOME/.agents/skills`；如需使用，可显式传入 `--mount-global-skills` 或使用 `--skills-dir /path/to/skills`（支持重复传参，均以只读方式挂载进容器）。

### 1.3 权限配置说明

`scripts/up-full.sh` **默认无权限限制**（`--permission-mode allow`，等价于对 `file_read`、`file_write`、`command_work_dir`、`http_hosts` 全部设置 `allow = ["*"]`、`default = "allow"`，且 `allowed_workspace_dirs = ["/"]`）。如需收紧权限，可通过命令行参数按预设或分项控制：

```bash
# 使用 ask 策略（仅默认放行工作目录与会话临时目录，越界访问需审批）
./scripts/up-full.sh --permission-mode ask \
  --base-url "https://api.openai.com/v1" --api-key "$OPENAI_API_KEY" --model "gpt-4.1"

# 使用 strict 策略（ask + 自动拒绝 ~/.ssh、~/.aws、~/.gnupg 读取及 /etc、/usr 写入）并额外放行指定域名
./scripts/up-full.sh --permission-mode strict \
  --allow-http "api.github.com,*.example.com" \
  --base-url "https://api.openai.com/v1" --api-key "$OPENAI_API_KEY" --model "gpt-4.1"

# 保持默认无限制，仅单独封禁部分敏感路径或限制写权限
./scripts/up-full.sh \
  --deny-read "$HOME/.ssh,$HOME/.aws" \
  --file-write-default ask --allow-write "$PWD" \
  --base-url "https://api.openai.com/v1" --api-key "$OPENAI_API_KEY" --model "gpt-4.1"
```

### 1.4 `up-full.sh` 常用参数说明

| 分类 | 参数 | 默认值 / 环境变量 | 说明 |
| :--- | :--- | :--- | :--- |
| **Release** | `--version <tag>` | `latest` (`RAGENTS_VERSION`) | 指定 Release Tag（如 `v0.1.12`）或 `latest` |
| | `--repo <owner/repo>` | `rikaaa0928/ragents` (`RAGENTS_GITHUB_REPO`) | GitHub 仓库 |
| | `--ext-index-url <url>` | `https://rikaaa0928.github.io/ragents/index.json` (`RAGENTS_EXT_INDEX_URL`) | 默认 4 层静态扩展仓库 `index.json` 地址 |
| | `--data-dir <dir>` | `${XDG_DATA_HOME:-~/.local/share}/ragents-full` | 缓存下载包、配置与 SQLite 数据目录 |
| | `--force-download` / `--download-only` / `--print-config` | `false` | 强制重新下载校验 / 仅下载生成配置不启动 / 打印生成配置 |
| **LLM** | `--base-url <url[,url2]>` | `RAGENTS_BASE_URL` | OpenResponses `/v1` 端点（支持逗号分隔多提供商） |
| | `--api-key <key>` / `--api-key-env <ENV>` | `RAGENTS_API_KEY` | 模型 API Key（仅通过环境变量传递，不写入 TOML 文件） |
| | `--model <name>` | `RAGENTS_MODEL` | 默认模型名 |
| | `--extra-header <K=V>` | 无 | 附加 HTTP 请求头（可重复传入） |
| | `--temperature` / `--max-output-tokens` | 无 | 默认采样温度与最大输出 Token |
| | `--auto-discover-models <bool>` | `true` (`RAGENTS_AUTO_DISCOVER_MODELS`) | 是否启动时请求 `/v1/models` 自动发现模型 |
| **服务/扩展** | `--bind <host:port\|port>` | `127.0.0.1:8080` | 控制面监听与端口映射地址 |
| | `--auth-token <token>` | `RAGENTS_AUTH_TOKEN` | 控制面与节点隧道静态 Bearer Token |
| | `--system-prompt <text>` | `RAGENTS_SYSTEM_PROMPT` | 集群全局系统提示词（`PromptParts` 第 1 段） |
| | `--node-id <id>` / `--max-runners <n>` | `node-local` (`node-container`) / `4` | 节点标识与最大并发 Runner 数 |
| | `--workdir <dir>` / `--prompt <text>` | 无 | 指定工作目录（容器中挂载为 `/workspace`）与单次执行 Prompt |
| | `--skills-dir <dir>` / `--include-global-skills <bool>` | — | 额外 Skills 目录（可重复）与是否扫描 `~/.agents/skills` |
| | `--compaction-trigger` / `--compaction-keep` | `510000` / `64000` | `compaction` 扩展触发阈值与保留最近 Token 数 |
| | `--apiserver-config` / `--daemon-config` | 自动生成 | 指定自定义 TOML 覆盖脚本自动生成的配置 |
| **权限** | `--permission-mode <mode>` | `allow` (`RAGENTS_PERMISSION_MODE`) | 预设：`allow`/`unrestricted`（默认无限制）、`ask`（越界审批）、`strict`（`ask` + 敏感目录 `deny`） |
| | `--file-read-default` / `--file-write-default` | 随 `--permission-mode` | 单独覆盖文件读/写默认决策（`allow\|ask\|deny`） |
| | `--command-work-dir-default` / `--http-hosts-default` | 随 `--permission-mode` | 单独覆盖命令工作目录 / `wasi:http` 默认决策（`allow\|ask\|deny`） |
| | `--allow-read` / `--deny-read` | 无（strict 含 `~/.ssh` 等） | 追加 `file_read` 放行/拒绝路径（可重复或逗号分隔） |
| | `--allow-write` / `--deny-write` | 无（strict 含 `/etc,/usr`） | 追加 `file_write` 放行/拒绝路径（可重复或逗号分隔） |
| | `--allow-work-dir` / `--deny-work-dir` | 无 | 追加 `command_work_dir` 放行/拒绝路径 |
| | `--allow-http` / `--deny-http` | 无 | 追加 `http_hosts` 放行/拒绝域名（支持 `*.domain`） |
| **容器** | `--container` / `-d, --detach` | `false` | 启用容器运行模式 / 后台运行 |
| | `--container-runtime <auto\|docker\|podman>` | `auto` | 指定容器引擎 |
| | `--container-platform <linux/amd64\|linux/arm64>` | 自动探测 | 指定目标容器平台与对应的静态 `musl` 发行包 |
| | `--container-image` / `--no-container-prep` | `debian:bookworm-slim` | 指定运行镜像 / 跳过运行工具安装直接启动 |
| | `--container-name` / `--container-port` / `--container-network` | `ragents-full` / 同 `--bind` | 容器名、内部端口与 `--network` 模式 |
| | `--mount <host:ctr[:opts]>` / `--mount-global-skills` | 无 | 额外绑定挂载目录 / 只读挂载宿主机 `~/.agents/skills` |

---

## 2. 从源码构建与手动准备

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

## 3. 手动快速使用

### 3.1 单机 All-in-One 模式（`ragents up`）

在单进程内同时拉起 `apiserver` 与本地 `daemon`，适合本地体验或单机任务：

```bash
./target/release/ragents up \
  --bind 127.0.0.1:8080 \
  --db .ragents/control.sqlite3 \
  --daemon-config /path/to/daemon.toml
```

### 3.2 分布式集群部署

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

### 3.3 常用 CLI 操作

```bash
# 查看集群节点与模型目录
ragents --server http://127.0.0.1:8080 node list
ragents --server http://127.0.0.1:8080 model list
ragents --server http://127.0.0.1:8080 model refresh

# 管理声明式静态扩展仓库、集群扩展安装/升级与本地开发脚手架
ragents --server http://127.0.0.1:8080 ext repo add default https://rikaaa0928.github.io/ragents/index.json
ragents --server http://127.0.0.1:8080 ext install shell --version 0.1.0
ragents --server http://127.0.0.1:8080 ext upgrade
ragents --server http://127.0.0.1:8080 ext list

# 初始化第三方扩展仓库、生成扩展脚手架并构建 4 层静态仓库产物
ragents ext repo init ./my-ext-repo --name acme
ragents ext new my_tool --dir ./my-ext-repo --kind session_wasm
ragents ext build --extensions-root ./my-ext-repo --out-dir ./dist-registry

# 若将 .wasm 二进制托管到 GitHub Release、仅将轻量 JSON 元数据发布到 gh-pages：
ragents ext build --extensions-root ./my-ext-repo --artifacts-dir ./release-assets --stage-only
ragents ext build --extensions-root ./my-ext-repo --out-dir ./gh-pages \
  --base-url https://acme.github.io/exts \
  --wasm-base-url https://github.com/acme/exts/releases/download/ext%2Fmy_tool-v0.1.0 \
  --prune-unreferenced-blobs

# Pinned 模式：固定节点与工作目录执行（扩展由集群/节点目录自动解析缓存）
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

## 4. 文档导航

- **[配置指南 (docs/CONFIGURATION_GUIDE.zh-CN.md)](./docs/CONFIGURATION_GUIDE.zh-CN.md)**：环境变量、`apiserver.toml` / `daemon.toml` 全字段参考、权限策略与多级优先级。
- **[架构与存储设计 (docs/ARCHITECTURE.zh-CN.md)](./docs/ARCHITECTURE.zh-CN.md)**：核心不变量、双模调度与防脑裂机制、SQLite 表结构及后台进程托管/内核沙箱原理。
- **[RSI 架构与落地规划 (docs/RSI_DESIGN.zh-CN.md)](./docs/RSI_DESIGN.zh-CN.md)**：基于不可变核心 + 外部服务/扩展的递归自改进架构、能力分级、四维门控与演进路线。
- **[模块与接口文档 (docs/interfaces/README.md)](./docs/interfaces/README.md)**：`ragents-protocol`、三层扩展接口及跨模块 HTTP / SSE / WebSocket / IPC 接口契约。
- **[开发守则与联调流程 (docs/AGENTS.md)](./docs/AGENTS.md)**：三方贡献者可复制为本仓根目录 `AGENTS.md` 供自己的 Coding Agent 参考（根目录 `/AGENTS.md` 已加入 `.gitignore`，不会误提交）。
