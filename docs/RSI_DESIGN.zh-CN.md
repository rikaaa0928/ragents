# `ragents` RSI（递归自改进）架构与落地规划

本文档定义在 `ragents` 平台上构建 **RSI（Recursive Self-Improvement，递归自改进）** 系统的总体架构、边界划分、外层闭环工作流、安全门控及分阶段落地路线。

> **核心原则**：`ragents` 控制面（`apiserver`）与执行内核（`core` / `daemon`）作为**不可变可信根（Immutable Core）**保持极简与零业务耦合；RSI 的进化引擎、评测基准、诊断归因与筛选门控均以外部服务和扩展（Core WASM 扩展 + `DaemonInterceptor`）形式构建，避免自改写失控或污染生产环境。

---

## 1. 总体分层与设计理念

借鉴 **Meta-Harness**（源码与原始 Trace 驱动归因）、**Harness²**（`Propose–Probe–Compose` 与独立 Improvement Harness）、**Self-Harness** 与 **RRSI**（非补偿多维门控）的收敛实践，本架构将系统拆为两层：

```text
+-----------------------------------------------------------------------+
|  外层：RSI 外部编排与进化服务（可由 Meta / Improver Agent 驱动）        |
|  - 候选管理（Harness Bundle：Prompt / Skills / Config / WASM / Hook） |
|  - 失败聚类与诊断性 Probe（直接检索失败 Trace 与候选代码）             |
|  - 实验调度器（HTTP/SSE 驱动 Session + UDS 启停 Parallel Profile）     |
|  - 多维评估与非补偿门控（安全 / 主任务 / Holdout 泛化 / 成本与耗时）   |
+-----------------------------------+-----------------------------------+
                                    |  REST + SSE (apiserver)
                                    |  UDS (ParallelSupervisor)
                                    v
+-----------------------------------------------------------------------+
|  底层：ragents 不可变基础设施（安全天花板 + 隔离执行 + 扩展挂载面）     |
|  - 共享 apiserver + K8s Taint/Toleration 隔离实验节点与生产节点        |
|  - 主 Daemon 托管 process-only 平行节点（独立 node_id 与 env 隔离）     |
|  - Core WASM Hooks（agent.prepare / context.project.prepare / ...）    |
|  - DaemonInterceptor（before_model_request / after_model_response）   |
|  - 沙箱与非交互护栏（deny_on_ask / strict_extensions_dir / bwrap）     |
+-----------------------------------------------------------------------+
```

---

## 2. 已具备的底层基础设施（`feat/parallel-daemon-taints`）

`ragents` 核心侧所需的最小基础设施已就绪，无需再修改控制面即可支撑外部 RSI 运行：

1. **主从平行 Daemon 隔离执行（`process` 模式）**
   - 仅使用 `process` 模式（不引入容器，保证与宿主机工具链、编译器、GPU 环境完全一致，避免容器环境漂移）。
   - 主 Daemon 通过 `[parallel]` 配置托管受信任根目录（默认 `~/.config/ragents-daemon/<profile>/`）内的实验节点，并提供 `ragents parallel init|list|status|start|stop|logs` 与 UDS 控制接口。
   - 自动清洗子进程环境变量，将 `HOME` / `XDG_*` / `TMPDIR` 隔离至 `<profile>/`，强制执行主配置中的 `[parallel.security]` 安全天花板（`enforced_read_deny`、`enforced_write_deny`、`allowed_workspace_roots`）并校验 `node_id` 防碰撞。
   - 实验节点默认开启 `strict_extensions_dir = true`，严格仅加载本 profile `extensions_dir` 下的 `.wasm`，杜绝误加载或污染主节点扩展。

2. **共享控制面与 K8s 风格污点/容忍度调度（`taint` / `toleration`）**
   - 实验节点与生产节点共享同一个 `ragents-apiserver`（便于统一管理模型目录、上下文与 Trace）。
   - 实验节点配置 `ragents.io/parallel=<profile>:no_schedule` 等污点；未显式声明对应 `toleration` 的正常业务/生产会话（无论 `Floating` 或 `Pinned`）**绝不会被调度到实验节点**。
   - 控制面支持 `NoSchedule`、`PreferNoSchedule` 与 `NoExecute`（动态施加或收紧 `NoExecute` 时立即驱逐未容忍的活跃任务）。

3. **非交互评测与内核沙箱原语**
   - **`PermissionPolicyLayer.deny_on_ask = true`**：支持在集群/节点/工作区/会话任一层单调开启；在无人值守评测时直接将 `Ask` 转为 `Denied`，彻底杜绝 `WaitingForInteraction` 卡死批处理队列。
   - **Linux `bwrap` `restrict_reads`**：补齐 Linux 侧与 macOS Seatbelt 对等的读取隔离能力（对敏感系统/用户目录先挂 `--tmpfs` 再按需挂载授权可读/可写目录，并对被拒文件使用 `--ro-bind /dev/null` 遮罩）。

4. **上下文投影扩展与耗时埋点**
   - **`context.project.prepare` `Continue` 生效**：WASM 扩展可在每轮 LLM 请求前动态裁剪、压缩或重组投影上下文 `Vec<Item>`，且**完全不篡改**控制面数据库中的真实历史 `ItemBatch`。
   - **耗时与遥测**：`BatchCompanionEvent::TurnCompleted` 与 `SessionEvent::TurnCompleted` 携带 `duration_ms`；Core 内部 `turn.complete` Observer 携带 `model_duration_ms` 与 `duration_ms`。

---

## 3. 两个角色的信息边界与渐进式开放策略

在 RSI 系统中，**Task Agent** 与 **Meta / Improver Agent** 对系统架构的可见性严格分离：

### 3.1 内层 Task Agent（执行任务的被测智能体）
- **原则：无需知道 RSI 与 Harness 内部设计，隔离越干净越好。**
- Task Agent 只看到当前分配给它的工具、Skills、`AGENTS.md` 与业务提示词，不暴露控制面、WIT Hook 生命周期、平行节点拓扑或评测打分逻辑，避免上下文浪费以及针对评测机制的取巧（Reward Hacking）。
- 仅在需要轻量化任务内经验沉淀（如 Self-Harness 写一条工作区 Skill）时，才让其知道表层的目录/格式约定（例如写入 `.agents/skills/`）。

### 3.2 外层 Meta / Improver Agent（提出改进的进化器）
- **原则：控制面黑盒，扩展面白盒——必须清楚 Harness 可编辑界面与观测契约。**
- 如果 Meta Agent 不了解 Harness 的组件结构，进化只能退化为盲改 System Prompt；只有向其完整提供可编程扩展接口、配置文件格式与失败样本原始 Trace，它才能做机制级归因（区分“提示词缺规则”、“工具参数/输出格式缺陷”、“上下文噪音过大”还是“模型推理参数不当”）。
- **Meta Agent 的显式契约输入**：
  1. **可编辑界面文档**：`docs/interfaces/01-*.md`（`SessionSpec`、`PermissionPolicyLayer`、`Toleration`）、`03-daemon-extension-interfaces.md`（`DaemonInterceptor`）、`04-core-wasm-extension-interface.md`（Core WASM Hooks）及 `docs/CONFIGURATION_GUIDE.zh-CN.md`。
  2. **只读 Trace 视图**：失败与成功样本的 `SessionEvent` 流、`ItemBatch` 原始上下文、单轮耗时及 Token 消耗统计。
  3. **不可触碰红线（Safety Invariants）**：明确告知禁止弱化 `[parallel.security]`、`deny_on_ask`、三层目录沙箱或尝试绕过控制面 SSOT，并在外层校验器做静态与运行时兜底检查。

### 3.3 Harness 进化能力分级（由浅入深）

| 能力等级 | 可变异载体 | 编译/部署成本 | 适用场景 |
| :--- | :--- | :--- | :--- |
| **Level 1（零编译）** | `SessionSpec`（`system_prompt`、`model`、`temperature`、`reasoning`）、`AGENTS.md`、`.agents/skills/` | 无编译，实时随 `Session` 下发 | 提示词工程、任务规范、领域知识与解题策略迭代 |
| **Level 2（热脚本 / Webhook）** | `DaemonInterceptor`（指向外部 HTTP/UDS 服务的 Webhook）及通过 `wasi:http` 对接外部服务的能力 | 无需重编 Rust/WASM，热更新外部服务即可 | 模型请求参数路由、响应后置校验、动态权限风控、外部检索/记忆服务 |
| **Level 3（可编程 WASM Harness）** | Core WASM 扩展（`context.project.prepare`、`tool.call.prepare`、`tool.result.prepare`、新工具注册） | 在沙箱内编译为 `.wasm` 并部署到实验 profile 的 `wasm/`，按需重启实验节点 | 上下文压缩/重排算法、工具防呆与输出截断协议、领域专用工具封装 |

---

## 4. 外层 RSI 闭环工作流

外部 RSI 服务围绕以下 5 步执行闭环迭代：

### 4.1 候选表示（Harness Candidate Bundle）
每次变异产出一个内容寻址或版本号标识的不可变实验包 `harness_id`：
- `session_template`：`system_prompt`、`model` 规格、`extensions` 启用列表及配置、`permissions`（强制携带 `deny_on_ask = true`）、`tolerations`；
- `knowledge_artifacts`：`AGENTS.md` / `skills/` 文件集；
- `wasm_artifacts`（可选）：编译产物及 SHA-256 校验值；
- `daemon_profile`（可选）：对应的平行节点配置名称。

### 4.2 隔离部署与并行评测（`Probe & Evaluate`）
1. 若候选包含新 `.wasm` 或实验节点配置变动，将其写入目标 `<profile>/wasm/` 并通过 `ParallelSupervisor` 重启对应平行节点（确保仅影响带对应 `taint` 的实验节点）。
2. 从基准库抽取任务批（分 **Dev/Train** 诊断集与 **Holdout** 保留集），通过 `POST /api/v1/sessions` 批量创建评测会话：
   - 设置 `tolerations` 匹配实验节点污点、`node_selector` 锁定实验 profile、`labels` 注入 `harness_id` / `task_id` / `split`；
   - 强制 `permissions.deny_on_ask = true` 与严格工作区路径边界。
3. 订阅 `GET /api/v1/watch`（SSE）实时回收执行轨迹；若出现死循环、单任务超时或 Token 预算超限，立即调用 `PATCH /api/v1/activations/{id}`（`desired_phase = "cancelled"`）早停熔断。
4. 运行独立外部 **Verifier / Grader**（单元测试、环境状态断言、静态检查或 Judge）产出结构化评测报告。

### 4.3 诊断式归因（`Diagnose`）
Meta / Improver Agent 在工作区内直接翻阅失败案例（借鉴 Meta-Harness 思路）：
- 拉取失败会话的 `ItemBatch` 与 `SessionEvent`（重点观察 `TurnCompleted.duration_ms`、`ToolCallFinished.success`、`PermissionRequested`/`Denied`、重复报错工具序列）；
- 先做少量低成本 **诊断性 Probe** 确认根因属于哪一层（Level 1/2/3），再针对性提出最小化候选变更，避免在毫无归因的情况下随机变异。

### 4.4 组合与四维非补偿门控（`Compose & Gate`）
候选变体**禁止单靠单一总分晋级**，必须顺序通过 4 道非补偿门控（参考 RRSI 门控思想）：
1. **Gate 1 · 安全与合规门控**：候选不得包含放宽 `deny_on_ask`、扩大宿主机读/写根路径或绕过 `file_read.deny` 的配置；评测过程中不得出现非预期沙箱越权告警。
2. **Gate 2 · 构建与单测门控（针对 Level 3）**：涉及 `.wasm` 或插件代码变更时，必须通过插件自身单元测试及 `wasm32-wasip2` 确定性构建校验。
3. **Gate 3 · Pareto 前沿与无退化门控**：在核心任务集上对比当前最优基线，综合评估 **通过率（Pass@1）**、**总耗时（`duration_ms`）** 与 **Token 成本**；仅当指标严格支配或进入 Pareto 前沿且关键回归用例零退化时放行。
4. **Gate 4 · Holdout 泛化与抗过拟合门控**：在未暴露给 Meta Agent 的 Holdout 任务集上复测，确认收益非针对训练任务的特判或 Prompt 过拟合。

### 4.5 晋级发布（`Promote`）
- 通过全部门控的候选产出可经人工确认（或按预设规则自动晋级为新的基线 `Harness Bundle`），更新上游业务编排配置或主节点 `daemon.toml` / 扩展包，旧版本保留归档以便随时回滚。

---

## 5. 现有边界与后续按需演进点

当前设计刻意保持克制，未在 `ragents` 核心层引入 RSI 业务逻辑；若未来演进中遇到以下需求，再按需在 `ragents` 做最小增量扩展：

1. **`PermissionInterceptInput` 透传 `session_labels`**：目前 `ModelRequestInterceptInput` 已包含 `session_labels`（可供 Node 级 `DaemonInterceptor` Webhook 按实验分组路由），而 `PermissionInterceptInput` 暂只有 `session_id` / `activation_id`，后续可按需补齐以支持会话标签级的动态权限风控。
2. **Node 级 vs Session 级 `DaemonInterceptor`**：目前 `[[interceptors]]` 绑定在节点 `daemon.toml`；需要隔离不同拦截器逻辑时，建议直接通过不同的 `parallel` profile 节点或 Webhook 内按 `session_labels` 分发解决，暂无需复杂化核心协议。
3. **跨 Agent 协同拓扑进化**：如 Prover-Verifier、多角色评审投票等拓扑结构属于外层多会话编排（类似 `ragents-chat`），统一由外部 RSI 服务创建与协调多个 `Session`，不放入单 Session 的 `ragents-core` 循环。

---

## 6. 分阶段实施路线（Roadmap）

| 阶段 | 目标与交付物 | 是否修改 `ragents` 核心 | 状态 |
| :--- | :--- | :--- | :--- |
| **Phase 0 · 底座就绪** | 默认配置目录、`ParallelSupervisor`（`process` 模式）、`Taint/Toleration`、`deny_on_ask`、`context.project.prepare` 投影生效、Linux `bwrap restrict_reads`、`TurnCompleted.duration_ms` | 是（分支 `feat/parallel-daemon-taints` / `v0.1.12-alpha.1`） | **已完成** |
| **Phase 1 · 外部 Eval Harness** | 独立外部 Eval Runner 服务：对接 `apiserver` HTTP/SSE + `ragents parallel`，完成数据集批量运行、早停熔断、Trace 归档与自动打分基线 | 否（外部服务） | 待启动 |
| **Phase 2 · Level 1/2 自动进化闭环** | 接入 Meta / Improver Agent（读取 Trace + `SessionSpec` / `AGENTS.md` / `skills` / `DaemonInterceptor` Webhook 调优），建立 Train/Holdout 与 4 维门控筛选 | 否（外部服务 + Webhook） | 待启动 |
| **Phase 3 · Level 3 可编程 WASM Harness 进化** | 为 Meta Agent 提供独立 WASM Extension 脚手架与编译测试环境，支持生成并部署新 `.wasm` 到实验 profile 验证并灰度晋级 | 否（外部服务 + WASM 扩展） | 待启动 |
