# `ragents` 配置与部署指南

本文档汇总 `ragents` 全部环境变量、控制面与节点配置结构、多级合并优先级以及权限规则说明。

---

## 1. 环境变量一览

| 变量名 | 适用组件 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `RAGENTS_SERVER_URL` | `cli` / `daemon` | `http://127.0.0.1:8080` | 连接 `ragents-apiserver` 的地址（可被 `--server` 或 `daemon.toml` 覆盖） |
| `RAGENTS_AUTH_TOKEN` | `apiserver` / `daemon` / `cli` | 无 | 集群控制面静态 Bearer 鉴权 Token（可被 `--auth-token` 覆盖） |
| `RAGENTS_APISERVER_CONFIG` | `apiserver` | 无 | `apiserver.toml` 配置文件路径（也可通过 `--config` 指定） |
| `RAGENTS_SYSTEM_PROMPT` | `apiserver` / `up` | 无 | 初始化写入 `store_meta.cluster_system_prompt` 的集群全局提示词（`PromptParts` 第 1 段） |
| `RAGENTS_BASE_URL` | `apiserver` / `daemon` / `up` | 无（兜底本地 `127.0.0.1:8000/v1`） | OpenResponses 模型端点地址；在 `apiserver` 中支持逗号分隔多个提供商 URL |
| `RAGENTS_API_KEY` | `apiserver` / `daemon` / `up` | `sk-placeholder` | 默认模型 API Key；**`SubprocessExecutor` 启动子进程时自动从环境剥离** |
| `RAGENTS_MODEL` | `apiserver` / `daemon` / `up` | `gpt-4.1` | 集群或节点默认模型名 |
| `RAGENTS_AUTO_DISCOVER_MODELS` | `apiserver` / `daemon` | `true` | 是否启动时自动请求提供商 `/v1/models` 发现可用模型 |
| `RAGENTS_USE_CLUSTER_MODELS` | `daemon` | `true` | 是否继承 `api-server` 统一下发的集群模型目录与凭据 |
| `RAGENTS_EXTENSIONS_DIR` | `daemon` | `/etc/ragents/wasm` 或 `~/.config/ragents/wasm` | 节点本地 `.wasm` 插件搜索目录 |
| `RAGENTS_ALLOWED_WORKSPACE_DIRS` | `daemon` | `/tmp` | 逗号分隔的允许作为 `Pinned` 会话 `workspace_path` 的父目录白名单（`/tmp` 始终包含） |
| `RAGENTS_WORKER_BIN` | `daemon` | 当前 `ragents` 可执行文件 | 自定义 `ragents-core-worker` 子进程二进制路径 |

---

## 2. 控制面模型目录配置（`apiserver.toml`）

当模型接入统一由中心控制面管理时，可通过 `ragents apiserver --config /etc/ragents/apiserver.toml`（或环境变量 `RAGENTS_APISERVER_CONFIG`）配置多提供商与模型覆盖；运行时可通过 `POST /api/v1/models/refresh` 热刷新：

```toml
auto_discover_models = true
default_model = "gemini-3.8-flash"

[[providers]]
name = "rosetta-main"
base_url = "https://gateway.example.com/v1"
api_key_env = "RAGENTS_API_KEY"
default_temperature = 0.2
default_max_output_tokens = 8192

[providers.extra_headers]
x-route = "primary"

# 可选：针对具体模型单独覆盖端点、密钥或默认推理参数
[models."gpt-4.1"]
base_url = "https://api.openai.com/v1"
api_key_env = "OPENAI_API_KEY"
default_temperature = 0.1
```

---

## 3. 节点守护进程配置（`daemon.toml`）

```toml
# ============================================================================
# 1. 节点身份、并发与路径边界
# ============================================================================
node_id = "amd-fedora-01"
server_url = "https://ragents-api.example.com"
# auth_token = "tok_..."

# "subprocess"（默认推荐，独立子进程隔离）| "in_process"
executor_mode = "subprocess"
max_concurrent_runners = 8
# max_turns = 50
# 单次 LLM 响应允许的最大工具调用数量（默认 10，设 0 表示不限制；超限先打回重调，连续 3 次超限后自动补一句限制提示再试，仍超限则报错等待人工处理）
max_tool_calls_per_turn = 10

# 每次 daemon 注册时刷新 NodeSpec.node_prompt（可被控制面 node_prompt_override 覆盖）
default_system_prompt = "You are a helpful AI engineering assistant."
default_model = "gemini-3.8-flash"

# 会话私有临时目录（$TMPDIR）与浮动工作区所在根目录（建议放在 /tmp 下的独立子目录）
temp_root_dir = "/tmp/ragents/daemon-tmp"

# 本地 .wasm 扩展目录（扩展按 name 解析为 ragent_<name>_extension.wasm 或 <name>.wasm）
extensions_dir = "/etc/ragents/wasm"

# Pinned 会话允许绑定的宿主机父目录白名单（/tmp 默认自动追加）
allowed_workspace_dirs = ["/home/user/src", "/home/user/models"]

# 是否继承控制面集群模型目录 & 自动拉取本地节点模型 /v1/models
use_cluster_models = true
auto_discover_models = true

[labels]
os_family = "linux"
gpu = "rocm"

# ============================================================================
# 2. 节点本地专有模型配置（可选，与集群目录合并并在本地优先覆盖）
# ============================================================================
[models."local-qwen"]
base_url = "http://127.0.0.1:8000/v1"
api_key = "local-token"
default_temperature = 0.2
default_max_output_tokens = 8192

# ============================================================================
# 3. 节点预装 WASM 扩展（也可由 SessionSpec 按扩展名动态挂载或覆盖 config）
# ============================================================================
[[extensions]]
name = "shell"
enabled = true
config = { default_timeout_seconds = 600, max_output_lines = 2000, max_output_bytes = 51200 }

[[extensions]]
name = "file_editor"
enabled = true

[[extensions]]
name = "image_viewer"
enabled = true

[[extensions]]
name = "agents_md"
enabled = true

[[extensions]]
name = "skills"
enabled = true
allowed_dirs = ["~/.agents/skills"]
config = { include_workspace = true, include_global = true }

[[extensions]]
name = "compaction"
enabled = true
# 除按 Token 阈值触发（trigger_tokens / keep_recent_tokens）外，亦内置按序列化字节数触发（默认 trigger_bytes = 64 MiB、keep_recent_bytes = 16 MiB，设 0 可关闭），避免大量历史附件撑爆上游 HTTP 请求体上限。
config = { enabled = true, trigger_tokens = 400000, keep_recent_tokens = 64000 }

# ============================================================================
# 4. 节点默认权限基线（仅内置放行三层受控目录，其余均默认 ask）
# ============================================================================
[default_permissions.file_read]
deny = ["/home/user/.ssh", "/home/user/.aws"]
allow = []
default = "ask"

[default_permissions.file_write]
deny = ["/etc", "/usr"]
allow = []
default = "ask"

[default_permissions.command_work_dir]
allow = []
default = "ask"

[default_permissions.http_hosts]
allow = []
default = "ask"

# ============================================================================
# 5. Daemon 拦截器扩展（详见 docs/interfaces/03-daemon-extension-interfaces.md）
# ============================================================================
# [[interceptors]]
# id = "model-param-tuner"
# driver = "wasm"                  # 或 "webhook"
# path = "/etc/ragents/plugins/tuner.wasm"
# allowed_dirs = ["/etc/ragents/certs"]
# hooks = ["before_model_request", "after_model_response", "evaluate_permission"]
# priority = 100
# timeout_ms = 2000
# fail_policy = "fail_closed"      # fail_closed | fail_open
# config = {}

# ============================================================================
# 6. 节点污点、隔离扩展目录与主控平行 Daemon（仅 process 模式）
# ============================================================================
# strict_extensions_dir = true     # 严格仅从本机 extensions_dir 解析，不回退 /etc 或 ~/.config/ragents/wasm
# [default_permissions]
# deny_on_ask = true               # 非交互模式：任何原本触发 Ask 的请求直接拒绝，不阻塞
#
# [[taints]]
# key = "ragents.io/parallel"
# value = "exp-1"
# effect = "no_schedule"           # no_schedule | prefer_no_schedule | no_execute
#
# [parallel]
# enabled = true
# trusted_roots = ["~/.config/ragents-daemon"]
# max_daemons = 8
# [parallel.security]
# enforced_read_deny = ["~/.ssh", "~/.aws", "~/.gnupg"]
# enforced_write_deny = ["/etc", "/usr"]
# allow_host_network = true
```

---

## 4. 默认配置目录、多级优先级与权限合并规则

1. **默认配置文件加载**：`ragents apiserver`（未传 `--config`）按 `$RAGENTS_APISERVER_CONFIG` $\rightarrow$ `$RAGENTS_CONFIG_DIR/apiserver.toml` $\rightarrow$ `$XDG_CONFIG_HOME/ragents/apiserver.toml` $\rightarrow$ `~/.config/ragents/apiserver.toml` $\rightarrow$ `/etc/ragents/apiserver.toml` 自动发现；`ragents daemon`（未传 `--config`）按 `$RAGENTS_DAEMON_CONFIG` $\rightarrow$ 同目录顺序自动发现 `daemon.toml`，并支持以 `daemon.toml` 所在目录为基准解析相对路径。
2. **模型与参数**：`队列消息 model_override` $\succ$ `SessionSpec.model` $\succ$ `daemon.toml default_model` $\succ$ `集群 default_model`；后端连接凭据优先匹配节点本地 `[models.<name>]`，再回退至经安全隧道获取的集群 `ResolvedModelProvider`。
3. **WASM 扩展**：以 `daemon.toml` `[[extensions]]` 为基线字典，`SessionSpec.extensions` 按 `name` 合并或覆盖 `enabled` / `config` / `allowed_dirs` / `filter_env`；本地 `.wasm` 磁盘路径仅由节点 `extensions_dir` 解析（配置 `strict_extensions_dir = true` 或显式设置 `extensions_dir` 时严格隔离不回退公共目录）。
4. **五层权限合并顺序（以 `api-server` 为 SSOT）**：
   `内置三层受控目录 (workspace_root / extra_tmp_dirs / session_tmp_dir)` $\rightarrow$ `NodeSpec.base_permissions` $\rightarrow$ `NodeSpec.granted_permissions` $\rightarrow$ `NodeSpec.workspace_permissions[workspace_root]` $\rightarrow$ `SessionSpec.permissions`（同时合并启用扩展的 `allowed_dirs` 只读许可与运行时 `AllowOnce`/`AllowActivation` 内存授权）。任一层存在 `deny_on_ask = true` 时强制关闭人工交互等待。
5. **单规则集判定原则**：`deny` 绝对最高（其中 `file_read.deny` 在策略层、WASI 层及 OS 内核沙箱层均不可绕过） $\succ$ `allow`（同路径及未禁止子树的 `file_write.allow` 自动覆盖 `file_read`） $\succ$ `default`（默认 `ask`）。
6. **主从平行 Daemon 生命周期与安全天花板**：主 Daemon 经受控 UDS（`parallel-supervisor.sock`）以 `process` 模式托管 `trusted_roots/<profile>/daemon.toml`，自动清洗子进程环境变量（重写 `HOME`/`XDG_*`/`TMPDIR` 隔离到 profile 目录，清理多余 `RAGENTS_*`），并在内存合并强制 `parallel.security` 的拒绝边界与独立 `node_id` 防碰撞校验；`ragents parallel init|list|status|start|stop|logs` 可直接脚手架生成并管理各实验节点。
