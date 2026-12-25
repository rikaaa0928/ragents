# `ragents` 核心架构与存储设计

本文档聚焦 `ragents` 平台内部的**架构不变量、调度与防脑裂机制、SQLite 持久层结构及宿主进程/内核沙箱实现**；各模块对外及模块间的详细接口契约统一参见 [docs/interfaces/README.md](./interfaces/README.md)。

---

## 1. 核心架构不变量（Invariants）

- **INV-001 控制面 SSOT**：`Node`、`Session`、`SessionQueue`、`Activation`、`ItemBatch`、`SessionEvent` 与多层权限策略唯一持久事实保存在 `ragents-apiserver`。
- **INV-002 上下文只追加**：`ItemBatch` 按单调 `batch_seq` 原子追加，严禁覆盖、截断或篡改历史批次。
- **INV-003 原生 OpenResponses 类型**：上下文存储与传输统一使用 `openresponses_rust::Item`。
- **INV-004 原子提交与全局修订号**：每个 `ItemBatch` 必须与其配套 `SessionEvent` 及状态投影在同一 SQLite 写事务内提交，并分配全局单调递增的 `ResourceVersion`。
- **INV-005 血缘有向无环**：`SessionSpec.sources` 在创建时绑定为已存在父会话的固定闭区间 `ContextPos` 切片，零复制展开且天然无环。
- **INV-006 单 Session 单活跃激活**：同一时刻单个 Session 至多有 1 个非终态活跃 `Activation`（`Scheduled` / `Running` / `WaitingForInteraction` / `Cancelling`）。
- **INV-007 Pinned 与 Floating 隔离**：`Pinned` 任务永不跨机器迁移；`Floating` 任务不绑定宿主固定目录，支持断线故障重调度。
- **INV-008 凭据零外泄**：本地 `[models]` 密钥不进入 `SessionSpec`、`ConfigRevision` 或 `SessionEvent`；子进程 `ragents-core-worker` 仅经一次性受限通道与父进程代理调用模型，不读取 `RAGENTS_API_KEY`。
- **INV-009 内容寻址配置快照**：`Activation` 启动及 `agent.prepare` 后回写规范化 SHA-256 `ConfigRevision` 与 `PermissionSnapshot`，确保历史可精确审计。
- **INV-010 租约防脑裂（`lease_epoch` + `conn_id`）**：Daemon 所有状态回写携带派发时的 `lease_epoch`，服务端校验过期即拒；WebSocket 断线清理校验 `conn_id` 防止旧连接驱逐新连接。
- **INV-011 Core 与控制面解耦**：`ragents-core` 仅通过 `CoreHost` / `ModelBackend` 与宿主交互，不感知数据库或控制面网络。
- **INV-012 未知副作用不自动重放**：若节点在非终态运行期间失联，原 `Activation` 标为 `Interrupted`，不自动重跑未闭合的工具调用；由人工或上层显式发起 `resume`。

---

## 2. 双模调度与故障切换机制

`ragents-apiserver` 内置调度器与两阶段 `LeaseController`：

1. **`Pinned` 模式（绑定节点 + 目录）**
   - 准入校验 `node_id` 合法、目标路径为绝对路径且位于节点 `allowed_workspace_dirs` 内。
   - 若绑定节点当前为 `NotReady`，队列消息保留等待；若运行期间租约超时，`lease_epoch += 1` 并将 `Activation` 置为 `Interrupted`，**绝不迁移至其他节点**。
2. **`Floating` 模式（无固定目录 + 自动故障漂移）**
   - 优先调度至该 `Session` 最近绑定的健康节点（其次按并发余量、标签选择器 `node_selector` 与模型匹配度选择）；Daemon 自动以 `extra_tmp_dirs[0]`（若空则为 `session_tmp_dir`）作为工作区根。
   - 若处于 `Scheduled`（尚未启动）时节点租约超时，自动递增 `lease_epoch` 派发至其他健康节点并发出 `ActivationRescheduled`。
   - 若处于 `Running` 期间节点失联，先标为 `Interrupted`；后续续跑或新队列消息自动调度到新健康节点并拉取完整历史 `ItemBatch`。
3. **两阶段租约巡检与原子对账**
   - 心跳过期先进入 5 分钟运行期宽限，并结合节点心跳/重连携带的 `running_activation_ids` 双向核对，精准识别并回收孤儿占用而不误杀长耗时推理。

---

## 3. SQLite WAL 持久层表结构（`crates/ragents-apiserver/src/store/schema.rs`）

开启 `journal_mode = WAL`、`foreign_keys = ON` 与单写串行事务提交：

| 表名 | 用途 | 关键字段 / 约束 |
| :--- | :--- | :--- |
| `store_meta` | 全局元数据键值 | `global_resource_version`、`extension_revision`、`extensions_seed_hash` |
| `cluster` | 集群单例四段式配置与状态 | `cluster_id='cluster'`、`spec_json`、`mut_spec_json`、`status_json`（脱敏不存密钥） |
| `nodes` | 计算节点状态与租约 | `node_id (PK)`、`resource_version`、`spec_json`、`status_json`、`lease_expires_at` |
| `sessions` | 会话声明与最新投影 | `session_id (PK)`、`generation`、`scheduling_mode`、`bound_node_id`、`labels_json`、`spec_json`、`status_json` |
| `session_sources` | 会话派生血缘 | `(child_session_id, source_order)`、`source_kind`、`from_context_pos..=through_context_pos` |
| `session_compactions` | 三会话压缩接力关系 | `from_session_id (PK)`、`compaction_session_id (UNIQUE)`、`continued_session_id (UNIQUE)`、`compaction_generation` |
| `activations` | 单轮执行实例 | `activation_id (PK)`、`session_id`、`phase`、`assigned_node`、`lease_epoch` |
| `batches` | 只追加上下文批次 | `(session_id, batch_seq)`、`first_local_item_seq`、`last_local_item_seq`、`kind`、`payload_json` |
| `events` | 只追加全局事件日志 | `resource_version (PK)`、`(session_id, event_seq)`、`kind`、`payload_json` |
| `session_queue_messages` | `Realtime` / `Pending` 双队列 | `id (AUTOINCREMENT)`、`session_id`、`queue_kind IN ('realtime','pending')`、`content_json`、`tool_policy_json`、`model_override_json` |

---

## 4. 三层目录隔离、OS 内核沙箱与后台进程托管

### 4.1 三层受控目录模型
内置路径白名单**仅放行以下三层受控目录**（默认不放行全局 `/tmp`）：
1. **`workspace_root`（`.`）**：`Pinned` 模式为绑定的项目目录；`Floating` 模式为房间共享临时目录（或回退到 `session_tmp_dir`）。
2. **`extra_tmp_dirs`**：群组/房间级共享临时目录（如 `/tmp/ragents/rooms/<room_id>`）。
3. **`session_tmp_dir`**：单会话独占私有目录（自动注入子进程 `$TMPDIR`）。

### 4.2 OS 内核级命令沙箱（`ragents-core/src/sandbox/`）
- **macOS**：通过 `/usr/bin/sandbox-exec`（Seatbelt）限制读写与工作目录边界。
- **Linux**：通过 `/usr/bin/bwrap`（Bubblewrap）挂载只读根并仅绑定授权读写目录。
- **精细化鉴权保护**：`setuid`/`setgid` 程序（如 `/bin/ps`）与系统受保护可执行目录（`/bin`、`/usr/bin` 等）严格按单文件放行，不在审批时折叠放行整级父目录；支持捕获沙箱越界路径并自动走交互审批后重试执行。

### 4.3 宿主后台进程管理器（`ProcessManager`）
进程管理器驻留在常驻进程 `ragents-daemon` 中（因此 `lifecycle = "session"` 进程天然跨 `Activation` 与上下文压缩存活）：
- **进程组干净回收**：Unix 下通过 `setpgid(0, 0)` 隔离进程组；停止或超时清理时直接向 `-pgid` 发送 `SIGTERM`，宽限期后升级 `SIGKILL` 清理整棵子进程树。
- **三路环形日志采集**：同时采集 `stdout`、`stderr` 与按时序合并的 `combined` 缓冲，支持 `tail_lines` 与 `offset` 增量查询。
- **150ms 启动探测**：`shell(wait=false)` 启动后短暂等待 `150ms`，若瞬间因沙箱拦截失败则立即可触发交互审批，否则立即返回 `{ process_id, pid }`。
- **自然退出实时唤醒**：非主动杀死的后台进程退出时，Daemon 通过 `PushRealtimeMessage` 向所属 Session 注入 `[System Notification: Background Process Exited]`（携带 `process_id`、`pid`、`command`、`exit_code`、`duration_ms`），并推送 `BackgroundProcessExited` 事件（若原 Activation 已结束则通过 `ReportSessionProcessExited` 补报）。
- **内置 `extensions/shell` 暴露工具**：`shell`（支持 `wait`、`lifecycle`、`timeout` / `timeout_seconds`；阻塞输出超过 2000 行或 50KB 自动保留尾部并落盘临时文件）、`process_status`、`process_logs`、`process_stop`。
