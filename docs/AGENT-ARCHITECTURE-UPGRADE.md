# RelayOps Agent 架构分阶段升级路线

> 本文是 [项目选型](./项目选型.md) 的实施手册。目标是在保留现有后端能力的基础上，将 RelayOps 的 Agent 部分升级为可解释、可恢复、可评测的 Supervisor 多 Agent 系统。本文只规划后续增量，不重复实现已经完成的功能。

## 1. 升级目标

最终 Agent 链路如下：

```text
Incident
  -> Incident Router
  -> Investigation Supervisor
      -> Metrics Agent
      -> Logs Agent
      -> Change Agent
      -> Topology Agent
      -> Runbook Agent
  -> Evidence Ledger / Validator
  -> 有界证据补查
  -> Diagnosis Agent
  -> Remediation Planner
  -> Policy / Human Approval
  -> Executor
  -> Verification
  -> Trace / Replay / Evaluation
```

核心原则：

1. Core/PostgreSQL 是 Incident、AgentTask、Approval 和 Execution 的业务事实来源。
2. LangGraph 只负责编排一次 AgentRun 内部的节点、分支、循环和中断。
3. LLM 负责规划、归纳和处理不确定性；代码负责权限、预算、证据校验和状态一致性。
4. 专家 Agent 按数据域划分，不使用无业务边界的角色扮演 Agent。
5. 主流程采用 Plan-and-Execute 与有界重规划，不实现无界 ReAct。
6. 只读工具可以通过 MCP 接入，生产写操作必须经过 Core、审批和隔离 Executor。
7. 每一个准确率、延迟和吞吐数字都必须来自可复现测试，不得先写结论再补数据。

## 2. 当前基线

### 2.1 已经实现，禁止重复建设

- Go Core、PostgreSQL 业务状态和内部 API；
- AgentTask、Lease、Heartbeat、Fencing Token 和阶段 Checkpoint；
- Python/FastAPI Agent Runtime；
- Coordinator 与 Metrics、Logs、Deploy、Runbook 调查能力；
- `asyncio.TaskGroup` 并行调查；
- Skill Catalog 和确定性 Skill Router；
- Tool Governance、白名单、预算和调用审计；
- Agent Harness、超时、取消、重试、熔断、Bulkhead、缓存和 Singleflight；
- Evidence Ledger、冲突检测和缺失证据检查；
- Context Builder 与确定性 Context Compression；
- MCP Observability Server 和内部 Tool Transport；
- LangGraph Dynamic Graph、SQLite Checkpointer、Interrupt 和 Shadow 对比；
- Core Approval、独立 Executor、幂等执行和 Verification；
- Trace、Prometheus、Replay、Validation/Holdout 和质量门禁。

### 2.2 当前真正需要解决的缺口

1. 正式路径仍以自研四阶段图为主，LangGraph 只在 Shadow 模式运行。
2. LangGraph Checkpoint 当前使用 SQLite，不适合多个 Agent Worker 共享恢复。
3. 当前 Specialist 更接近“按工具并行调用”，还没有形成统一的专家 Agent 子图契约。
4. 缺少独立 Topology Agent，无法完整表达微服务故障传播链。
5. 当前有证据缺口分析，但动态补查策略仍较简单。
6. Runbook 主要是固定检索，缺少关键词、向量和元数据联合的 Hybrid RAG。
7. LangGraph Interrupt、Core Approval 和 Executor 之间还需要明确唯一业务事实和恢复协议。
8. 缺少升级后完整的 Agent 并发、延迟、成本和质量对比报告。

## 3. 阶段总览

| 阶段 | 主题 | 主要结果 | 是否改变主流程 |
|---|---|---|---|
| 0 | 冻结事实与升级基线 | 契约、基线报告、ADR、验收命令 | 否 |
| 1 | LangGraph Primary 收敛 | 单一主调查图、Legacy 回归基线 | 是 |
| 2 | 共享 Checkpoint 与恢复 | PostgreSQL Saver、多 Worker 恢复 | 是 |
| 3 | Supervisor 与专家子图 | 统一 Agent 契约、Topology Agent | 是 |
| 4 | 有界动态调查 | Plan、Gap、Replan、Abstain | 是 |
| 5 | Runbook Hybrid RAG | pgvector、混合检索、证据引用 | 是 |
| 6 | 审批执行与验证收口 | Proposal、Interrupt、幂等、安全闭环 | 是 |
| 7 | 评测、性能与演示收口 | 可复现数据、压测报告、前端演示 | 否，主要是验证与展示 |

阶段之间必须顺序执行。每个阶段完成后独立测试、独立文档、独立 Git Commit，禁止一次提示词跨越多个阶段。

---

## 阶段 0：冻结事实、契约与基线

### 目标

在修改主流程前记录当前系统的真实行为，解决文档与代码可能不一致的问题，并为后续对比提供固定基线。

### 需要完成的逻辑

1. 核对当前正式调查路径：
   - `InvestigationGraph` 是正式结果来源；
   - `DynamicInvestigationGraph` 只在 `off|shadow` 模式运行；
   - Core Checkpoint 与 LangGraph Checkpoint 的职责分别是什么。
2. 冻结现有 Validation/Holdout 数据集，记录 Case 数量和 SHA256，避免升级时悄悄修改答案。
3. 运行并保存当前基线：
   - 根因匹配率；
   - Evidence Citation 完整率；
   - 冲突检测率；
   - 平均 Tool Calls；
   - 平均/P95 执行时间；
   - Context Token 和压缩率。
4. 定义下一阶段通用契约，但不替换现有流程：
   - `SupervisorPlan`；
   - `SpecialistRequest`；
   - `SpecialistResult`；
   - `InvestigationControlState`；
   - `ActionProposal`。
5. 新增 ADR，明确：
   - Core 是业务事实来源；
   - LangGraph 是 Agent 内部执行状态；
   - Legacy Graph 只作为升级期回归基线；
   - 校招项目不维护长期在线双轨。
6. 更新陈旧面试文档，不能再出现“项目没有调用 LangGraph StateGraph”之类与当前代码冲突的表述。

### 建议改动范围

- `services/agent/app/models.py`
- `services/agent/evals/`
- `services/agent/tests/`
- `docs/adr/`
- `docs/interview/`
- 新增阶段报告，例如 `docs/agent-upgrade/PHASE0.md`

### 本阶段不做

- 不切换正式 Agent Graph；
- 不增加 Topology Agent；
- 不增加 pgvector；
- 不修改 Executor；
- 不声称任何未经运行得出的性能提升。

### 验收标准

- 现有 Agent 测试全部通过；
- Validation 和 Holdout 报告可以重复生成；
- 数据集哈希、Git Commit、环境信息写入报告；
- 新增契约有序列化与反序列化测试；
- 文档准确区分 Legacy Primary 与 LangGraph Shadow；
- `git diff` 中不包含无关文件。

### Git 提交

```text
docs(agent): freeze architecture upgrade baseline
```

### Vibe Coding 提示词

```text
你现在负责 RelayOps Agent 架构升级阶段 0：冻结事实、契约与基线。只完成本阶段，不进入 LangGraph Primary 切换。

开始前完整阅读：
1. docs/项目选型.md
2. docs/AGENT-ARCHITECTURE-UPGRADE.md
3. docs/AGENT-HARNESS-OPTIMIZATION.md
4. docs/adr/006-agent-checkpoint-authority.md
5. services/agent/app/graph.py、dynamic_graph.py、stage_runner.py、models.py
6. services/agent/evals 与 services/agent/tests

先用代码证据写出当前事实，不允许根据旧文档猜测。保留现有 InvestigationGraph 正式路径和 DynamicInvestigationGraph Shadow 路径。冻结 Validation/Holdout 数据集，记录 Case 数量、内容哈希、Git Commit、环境和基线指标。新增 SupervisorPlan、SpecialistRequest、SpecialistResult、InvestigationControlState、ActionProposal 等向后兼容契约及测试，但暂时不要替换执行路径。

新增一份 ADR，明确 Core/PostgreSQL 是 AgentTask、Approval、Execution 的业务事实来源，LangGraph Checkpointer 只负责 AgentRun 内部节点状态。更新与实际代码冲突的 interview 文档。

要求：
- 使用 apply_patch 修改文件；
- 保留用户已有未提交改动，不覆盖无关文件；
- 运行 Agent 全量测试和基线评测；
- 不修改评测答案来让结果通过；
- 不添加 Topology、pgvector 或新框架；
- 输出修改文件、测试命令、报告路径、真实指标和遗留问题；
- 只暂存本阶段文件并独立提交，提交信息为 docs(agent): freeze architecture upgrade baseline；
- 完成后停止，不进入阶段 1。
```

---

## 阶段 1：LangGraph 成为正式调查主路径

### 目标

将当前已经实现的 LangGraph 动态图从 Shadow 候选收敛为正式调查编排，同时保留 Legacy Graph 作为离线回归基线，不长期在线双跑。

### 核心设计

第一步只改变“谁负责编排”，不同时重写专家 Agent 和 RAG：

```text
Core AgentTask
  -> Agent Worker
  -> LangGraph Primary
      -> PLAN
      -> INVESTIGATE
      -> AGGREGATE
      -> DIAGNOSE
  -> Core Complete
```

当前 `InvestigationGraph.run_stage()` 可以先作为 LangGraph Node 内部的稳定业务实现。等 Primary 稳定后，再在阶段 3 把 Specialist 拆成子图。这样能够把“框架切换”和“诊断语义变化”分开验证。

### 需要完成的逻辑

1. 将配置收敛为清晰模式：
   - `legacy`：仅用于本地回归和紧急诊断；
   - `langgraph`：正式主路径；
   - 删除长期运行的在线 `shadow` 双执行逻辑，Shadow 对比迁移到离线 Replay。
2. `thread_id` 固定等于 `agent_run_id`，一次 Incident 可以有多个 Run，但每个 Run 的图状态隔离。
3. LangGraph 节点必须发送现有 StepEvent 和 Trace，前端和 Core API 不因编排器切换而破坏。
4. Worker 领取 `INVESTIGATION` 任务后调用 LangGraph，而不是在 `for stage` 中重复维护另一套正式状态机。
5. Core Checkpoint 只保存：
   - `graph_version`；
   - `thread_id`；
   - `langgraph_checkpoint_id`；
   - 最后确认的业务阶段；
   - Skill 版本和 Manifest 哈希。
6. Legacy 与 LangGraph 使用相同输入、Tool Fixture 和 Reasoner 做离线对比。
7. 质量门禁未通过时配置默认保持 Legacy；通过后再将默认改为 LangGraph。

### 建议改动范围

- `services/agent/app/dynamic_graph.py`
- `services/agent/app/stage_runner.py`
- `services/agent/app/main.py`
- `services/agent/app/langgraph_checkpoint.py`
- `services/agent/evals/shadow.py` 或新增离线对比 Runner
- `services/agent/tests/test_dynamic_graph.py`
- `services/agent/tests/test_durable_worker.py`
- `.env.example`
- `compose.yaml`
- `docs/agent-upgrade/PHASE1.md`

### 状态不变量

- Core Task 没有合法 Lease/Fencing Token 时，Agent 不得写入 Step 或 Complete；
- LangGraph 不直接更新 Incident、Approval 和 Execution 表；
- 同一 `run_id` 重试不得重复执行已成功的 Tool 调用；
- Graph Version 不兼容时明确失败，不静默用旧状态恢复；
- 节点恢复不得重复发送业务副作用。

### 验收标准

- LangGraph 路径可以完整完成至少三类 Skill；
- Worker 在任意节点崩溃后能从 Checkpoint 恢复；
- Legacy 与 LangGraph 在固定数据集上的根因和 Citation 达到文档规定的质量门禁；
- 同一 Run 重试不会重复写入 StepEvent；
- `off|shadow` 的旧配置被明确迁移，不留下含糊分支；
- API 和前端事件契约保持兼容。

### Git 提交

```text
feat(agent): promote langgraph to primary investigation runtime
```

### Vibe Coding 提示词

```text
你现在负责 RelayOps Agent 架构升级阶段 1：将 LangGraph 收敛为正式调查主路径。只完成编排切换，不拆专家子图，不增加 Topology 和 RAG。

开始前阅读 docs/项目选型.md、docs/AGENT-ARCHITECTURE-UPGRADE.md、阶段 0 报告、ADR 006，以及 graph.py、dynamic_graph.py、stage_runner.py、langgraph_checkpoint.py、worker.py、core_client.py 和相关测试。

目标是让 Core AgentTask 继续负责租约、Fencing、Deadline 和终态，让 LangGraph 负责一次 AgentRun 内的节点、条件边和恢复。第一版允许 LangGraph Node 复用 InvestigationGraph.run_stage()，不要同时重写诊断语义。thread_id 必须稳定等于 run_id。Core Checkpoint 只保存 graph_version、thread_id、langgraph checkpoint 引用、最后业务阶段和 Skill Manifest 信息。

将长期在线 Shadow 迁移为离线 Replay 对比。配置最终只保留清晰的 legacy/langgraph 语义；先用质量门禁决定默认值，不能直接删除 Legacy 回归能力。保持现有 StepEvent、Trace、API 和前端兼容。

必须测试：正常完成、节点失败恢复、Worker 重启、旧 Fencing Token 拒绝、Graph Version 不兼容、重复 Run 幂等、Legacy/LangGraph 离线对比。

要求保留无关工作区修改，只提交本阶段文件。运行 Agent 全量测试与 Validation/Holdout 对比，生成 docs/agent-upgrade/PHASE1.md，记录真实结果。提交信息为 feat(agent): promote langgraph to primary investigation runtime。完成后停止，不进入阶段 2。
```

---

## 阶段 2：共享 PostgreSQL Checkpointer 与多 Worker 恢复

### 目标

消除 SQLite Checkpoint 的单机限制，使任意健康 Agent Worker 都可以恢复同一个 AgentRun，同时保持 Core 与 LangGraph 的状态边界。

### 核心设计

```text
Core PostgreSQL
├── agent_tasks / leases / business checkpoints
└── approval / execution / incident facts

LangGraph PostgreSQL Schema
└── graph threads / node checkpoints / pending writes
```

两类数据可以位于同一个 PostgreSQL 实例，但必须使用独立表或 Schema。业务代码不能直接依赖 LangGraph 内部表结构。

### 需要完成的逻辑

1. 使用 LangGraph PostgreSQL Checkpointer 或实现兼容 `BaseCheckpointSaver` 的 PostgreSQL Saver。
2. 增加独立连接池配置：
   - 最大连接数；
   - 获取连接超时；
   - statement timeout；
   - 空闲连接回收；
   - 健康检查。
3. Agent Worker 启动时执行 Checkpointer setup/migration，但要保证并发启动幂等。
4. Checkpoint 写入携带稳定 thread_id、checkpoint namespace 和 graph version。
5. 多 Worker 场景下仍由 Core Lease 决定谁可以继续 Run；LangGraph Checkpointer 不能代替 Fencing。
6. Worker A 失联后，Worker B 使用同一个 thread_id 恢复；Worker A 恢复网络后，其旧 token 写入必须被 Core 拒绝。
7. SQLite 仅保留为单元测试或显式本地模式，不再作为多实例默认。
8. 增加 Checkpoint 清理策略：只删除超过保留期且业务 Run 已终止的数据，不在热路径同步清理。

### 建议改动范围

- `services/agent/app/langgraph_checkpoint.py`
- `services/agent/app/main.py`
- `services/agent/app/stage_runner.py`
- `services/agent/requirements.txt`
- `services/agent/tests/test_dynamic_graph.py`
- `services/agent/tests/test_durable_worker.py`
- `compose.yaml`
- `.env.example`
- `docs/adr/006-agent-checkpoint-authority.md`
- `docs/agent-upgrade/PHASE2.md`

### 验收标准

- 两个 Worker 可以连接同一 Checkpointer；
- Worker A 中断后 Worker B 可以恢复，不重复成功节点；
- 旧 Fencing Token 的 Step、Checkpoint、Complete 全部返回冲突；
- 连接池耗尽时有明确错误、指标和超时，而不是永久等待；
- PostgreSQL 暂时不可用时 Worker 不丢任务，恢复后可继续；
- SQLite 模式仍可用于快速单元测试。

### Git 提交

```text
feat(agent): add shared postgres graph checkpointing
```

### Vibe Coding 提示词

```text
你现在负责 RelayOps Agent 架构升级阶段 2：共享 PostgreSQL LangGraph Checkpointer 和多 Worker 恢复。不要修改 Agent 的诊断算法、专家数量和 RAG。

完整阅读阶段 0、阶段 1 报告，ADR 006，Core AgentTask/Lease/Fencing 实现，以及当前 SQLiteCheckpointSaver。先画清 Core 业务 Checkpoint 与 LangGraph Node Checkpoint 的写入和恢复时序。

实现共享 PostgreSQL Checkpointer，优先使用 LangGraph 官方兼容方案；如果当前版本不适配，再实现 BaseCheckpointSaver 兼容层，但不得使用 pickle。LangGraph 表与 Core 业务表必须隔离，业务代码不能读取框架内部表。为 Checkpointer 配置独立连接池、获取超时、statement timeout、健康检查和关闭逻辑。

必须实现并测试：并发 setup 幂等、两个 Worker 共享状态、Worker A 崩溃后 Worker B 恢复、旧 Fencing Token 拒绝、PostgreSQL 短暂故障后恢复、连接池耗尽快速失败、终态 Checkpoint 异步清理。SQLite 只保留显式测试模式。

不要引入 Temporal，不要让 LangGraph 代替 Core Lease，不要新增业务表来复制全部 Graph State。运行 Agent 测试和相关 Go Core 测试，生成 docs/agent-upgrade/PHASE2.md。只提交本阶段文件，提交信息为 feat(agent): add shared postgres graph checkpointing。完成后停止。
```

---

## 阶段 3：Supervisor、统一专家子图与 Topology Agent

### 目标

把当前“Coordinator 生成工具列表并行调用”的实现升级为明确的 Supervisor + Specialist Subgraph，同时新增最有业务价值的 Topology Agent。

### 专家职责

| Agent | 输入 | 工具 | 输出重点 |
|---|---|---|---|
| Metrics | Incident + 时间窗 | metrics query | 趋势、异常幅度、时间关联 |
| Logs | Incident + 假设 | logs/trace query | 错误簇、首次出现、Trace 关联 |
| Change | 服务 + 环境 | deploy/config query | 发布、版本、灰度、配置变化 |
| Topology | 服务 + Trace/依赖 | topology query | 上下游路径、故障传播链 |
| Runbook | 根因候选 + 元数据 | runbook search | 历史案例、前置条件、风险 |

### 需要完成的逻辑

1. 增加统一契约：

```text
SpecialistRequest
- run_id
- incident
- hypothesis_ids
- time_window
- allowed_tools
- evidence_requirements
- deadline_at
- tool_budget
- token_budget
- trace_context

SpecialistResult
- agent_name/version
- status
- summary
- evidence[]
- missing_evidence[]
- conflicts[]
- tool_invocation_ids[]
- usage
- latency_ms
- error_class
```

2. Supervisor 根据 Skill Manifest 和 Incident Router 选择专家，而不是每次执行全部专家。
3. 独立专家使用干净、受限上下文，不共享完整对话历史，只通过结构化 Request 和 Evidence 交换信息。
4. 独立专家并行执行，但受到：
   - Run 全局并发限制；
   - 每类 Tool Bulkhead；
   - Provider Semaphore；
   - 子 Deadline；
   - 预算传播。
5. Topology Agent 新增只读工具：
   - 查询服务依赖；
   - 查询近期 Trace 调用边；
   - 返回 `source -> target -> symptom` 传播证据。
6. Topology Fixture 至少覆盖：
   - 单一依赖故障；
   - 级联超时；
   - 无关服务噪声；
   - 循环依赖或不完整拓扑。
7. Evidence Ledger 继续作为唯一证据聚合入口，专家不得直接拼接最终自然语言结论。

### 建议目录

```text
services/agent/app/agents/
├── supervisor.py
├── base.py
├── metrics.py
├── logs.py
├── change.py
├── topology.py
└── runbook.py
```

同时修改：

- `services/agent/app/dynamic_graph.py`
- `services/agent/app/models.py`
- `services/agent/app/tools.py`
- `services/agent/app/mcp_transport.py`
- `services/mcp-observability/server.py`
- `services/agent/skills/*.json`
- 对应测试和 Fixture
- `docs/agent-upgrade/PHASE3.md`

### 验收标准

- 每个专家有独立单元测试和 Schema 测试；
- Supervisor 能按 Incident 类型只选择必要专家；
- 多专家并行结果顺序不影响 Evidence Ledger 的确定性输出；
- 单个专家失败时可以返回 Partial，不拖垮整次调查；
- Topology Agent 能输出可引用的故障传播 Evidence；
- 专家无法调用 Manifest 未授权工具；
- 相比“全部专家运行”，路由后的平均 Tool Calls 有真实下降或至少不增加。

### Git 提交

```text
feat(agent): introduce supervisor specialist subgraphs
```

### Vibe Coding 提示词

```text
你现在负责 RelayOps Agent 架构升级阶段 3：实现 Supervisor、统一 Specialist Subgraph 和 Topology Agent。阶段 1、2 已完成，LangGraph Primary 和共享 Checkpointer 必须保持稳定。

先阅读项目选型、阶段 0～2 报告、现有 graph.py、dynamic_graph.py、governance.py、harness.py、evidence.py、skills.py、tools.py、MCP Server 和所有 Agent 测试。不要把每个 Tool 简单改名为 Agent，也不要让 Agent 互相自由聊天。

建立 agents 目录和统一 SpecialistRequest/SpecialistResult 契约。Supervisor 根据 Incident、Skill Manifest 和 required evidence 选择 Metrics、Logs、Change、Topology、Runbook 专家。专家必须使用受限上下文、白名单工具、子 Deadline 和独立预算，并返回结构化 Evidence；最终证据只允许通过 Evidence Ledger 聚合。

新增 Topology 只读能力，支持服务依赖和 Trace 调用边，设计稳定的 Evidence Schema 和 Fixture，覆盖单依赖故障、级联超时、噪声服务、不完整拓扑。MCP 和 internal transport 必须保持同一工具语义。

必须测试：路由正确性、专家并行、顺序无关、部分失败、超时传播、预算耗尽、越权工具、Topology 故障传播和 Schema 校验。比较升级前后平均 Tool Calls。不要做 RAG、重规划算法或审批改造。

生成 docs/agent-upgrade/PHASE3.md，只暂存本阶段文件并提交，提交信息为 feat(agent): introduce supervisor specialist subgraphs。完成后停止。
```

---

## 阶段 4：Plan-and-Execute、有界重规划与 Abstain

### 目标

让 Agent 面对证据不足和冲突时具备有限的动态调查能力，同时确保轮次、时间、Token 和 Tool Calls 都有硬上限。

### 动态调查状态机

```text
TRIAGE
  -> PLAN
  -> PARALLEL_SPECIALISTS
  -> AGGREGATE
  -> GAP_ANALYSIS
      -> evidence sufficient -> DIAGNOSE
      -> missing evidence -> REPLAN -> PARALLEL_SPECIALISTS
      -> unresolved conflict -> ABSTAIN
      -> budget exhausted -> PARTIAL_DIAGNOSIS
```

### 需要完成的逻辑

1. Supervisor 生成结构化 `SupervisorPlan`，内容包括：
   - 根因假设；
   - 需要的证据类型；
   - 选择的专家；
   - 每个专家允许的工具；
   - 完成条件；
   - 总预算和分配预算。
2. Gap Analyzer 使用确定性规则判断：
   - required evidence 是否缺失；
   - 是否有冲突；
   - 新一轮是否可能获得新证据；
   - 剩余时间和预算是否足够。
3. Replan 只能新增缺失证据对应的专家或 Tool，不允许完整重复上一轮。
4. 去重键建议使用：

```text
hash(run_id + specialist + tool_name + normalized_args + time_window)
```

5. 默认限制：
   - 最多三轮调查；
   - 最多 8～12 次 Tool Call，最终值以 Skill 配置为准；
   - 无新 Evidence 时立即停止；
   - 每轮必须缩小 `missing_evidence` 集合；
   - 冲突无法解决时不得输出高置信度根因。
6. 不保存模型的私有思维链，只记录可审计的：
   - hypothesis；
   - selected specialist/tool；
   - public decision reason；
   - Evidence ID；
   - stop reason。
7. Diagnosis 输出必须包含：
   - root cause；
   - confidence；
   - supporting evidence；
   - contradicting evidence；
   - limitations；
   - abstain reason。

### 本阶段不做

- 不实现无限 ReAct；
- 不增加 Critic Agent 在线互相辩论；
- 不让 LLM 自己决定权限；
- 不修改 Executor。

### 验收标准

- 证据充分时一轮结束；
- 缺失一种证据时只补查相关专家；
- 重复工具参数不会再次调用；
- 无新增 Evidence 时提前停止；
- 三轮、Deadline、Token 或 Tool Budget 任一耗尽都会终止；
- 冲突 Case 输出 Abstain 或低置信度 Partial；
- Prompt Injection 不能改变工具白名单和终止规则。

### Git 提交

```text
feat(agent): add bounded evidence replanning
```

### Vibe Coding 提示词

```text
你现在负责 RelayOps Agent 架构升级阶段 4：Plan-and-Execute、有界证据补查和 Abstain。不要实现通用 ReAct，不要加入 Agent 自由讨论。

阅读项目选型、阶段 0～3 报告、Supervisor/Specialist 契约、Evidence Ledger、Budget、Harness、Skill Manifest 和动态图测试。先画出 TRIAGE -> PLAN -> PARALLEL_SPECIALISTS -> AGGREGATE -> GAP_ANALYSIS -> REPLAN/DIAGNOSE/ABSTAIN 状态图。

实现结构化 SupervisorPlan。Gap Analyzer 必须以 required evidence、conflicts、remaining deadline、tool budget、token budget 和 new evidence count 为输入，使用确定性代码给出路由。Replan 只允许补充缺失证据，禁止原样重复上一轮；为 Specialist Tool Call 增加稳定去重键。

默认最多三轮，Tool Call 上限由请求和 Skill Manifest 共同决定。没有新增 Evidence 或 missing set 没缩小时提前停止。冲突无法消除时输出 Abstain；预算耗尽时输出带 limitations 的 Partial Diagnosis。不要保存私有思维链，只保存 hypothesis、选择原因、Evidence ID 和 stop reason。

补齐充分证据、单项缺失、多项缺失、无新增证据、冲突、超时、预算耗尽、重复调用和 Prompt Injection 测试。运行全量 Agent 测试与 Replay，生成 docs/agent-upgrade/PHASE4.md。只提交本阶段文件，提交信息为 feat(agent): add bounded evidence replanning。完成后停止。
```

---

## 阶段 5：Runbook 与历史 Incident Hybrid RAG

### 目标

让 Runbook Agent 可以基于真实可追溯知识生成建议，同时避免为校招项目引入独立 Milvus 集群。

### 检索架构

```text
Query Builder
  -> service/environment/incident_type 元数据过滤
  -> PostgreSQL Full-Text / keyword score
  -> pgvector semantic score
  -> recency / verified boost
  -> Top-K merge and rerank
  -> Citation Validator
```

### 需要完成的逻辑

1. 增加 Runbook/Incident Knowledge 数据模型：
   - document_id；
   - version；
   - source_type；
   - service/environment；
   - title/content；
   - chunk_index；
   - embedding；
   - verified；
   - created_at/updated_at；
   - content_hash。
2. 文档导入必须幂等：同一内容哈希不重复切块和嵌入。
3. Hybrid Score 初始形式可以是：

```text
score = lexical_weight * lexical_score
      + vector_weight * vector_score
      + metadata_boost
      + verified_boost
      + recency_boost
```

权重必须配置化，并通过 Eval 调整，不写死为宣传结论。
4. 检索前先做租户、服务、环境和权限过滤，再做相似度排序，避免先检索后过滤造成数据越权。
5. 每条返回结果必须携带：
   - document/chunk ID；
   - 版本；
   - 分数分解；
   - 内容哈希；
   - 来源；
   - 可引用文本摘要。
6. Runbook Agent 只能基于检索结果提出建议；没有匹配知识时明确返回缺失，不允许编造 Runbook。
7. pgvector 不可用时降级为 PostgreSQL Full-Text/关键词检索，整个 Agent Run 不应直接失败。
8. 增加离线检索评测：Precision@K、Recall@K、MRR、Citation Accuracy。

### 横向边界

- 选择 PostgreSQL + pgvector：数据量小、需要事务和元数据过滤，且项目已经使用 PostgreSQL；
- 不选择 Milvus：当前没有亿级向量规模和独立集群运维需求；
- 不使用纯向量搜索：错误码、版本号和服务名需要精确匹配；
- 不让 Agent 决定是否绕过权限过滤。

### 建议改动范围

- 新增 Core migration 和知识库 Repository/API；
- `services/agent/app/agents/runbook.py`
- `services/agent/app/tools.py`
- `services/agent/app/mcp_transport.py`
- `services/mcp-observability/server.py` 或独立只读 knowledge MCP server
- `services/agent/evals/`
- Fixture 与检索测试
- `compose.yaml`
- `docs/agent-upgrade/PHASE5.md`

### 验收标准

- 文档重复导入不产生重复 Chunk；
- 关键词、向量、混合检索都有独立测试；
- 服务名、错误码、版本号 Case 的混合检索不弱于纯向量；
- 跨租户和无权限内容不会出现在候选集中；
- pgvector 不可用时可以降级；
- Diagnosis 引用的 Runbook Evidence 可以定位到具体 Chunk；
- 评测报告包含真实 Recall@K/MRR，不修改 Holdout 调权重。

### Git 提交

```text
feat(agent): add hybrid runbook retrieval
```

### Vibe Coding 提示词

```text
你现在负责 RelayOps Agent 架构升级阶段 5：基于 PostgreSQL + pgvector 的 Runbook 与历史 Incident Hybrid RAG。不要引入 Milvus、Elastic 集群或通用知识库平台。

先阅读项目选型、阶段 0～4 报告、现有 RunbookSearch、Evidence、Core Repository/Migration 规范、MCP Transport 和 Eval Harness。设计版本化知识文档和 Chunk 契约，必须包含 tenant/service/environment/source/version/content_hash/verified 等字段。

实现幂等导入、PostgreSQL Full-Text/关键词检索、pgvector 语义检索、元数据前置过滤和可配置 Hybrid Score。权限过滤必须在候选检索前完成。每个结果返回 document_id、chunk_id、version、score breakdown、source 和 content hash，并转换为可引用 Evidence。

pgvector 不可用时降级为关键词检索。Runbook Agent 没有检索结果时必须明确报告知识缺失，禁止编造。增加独立 retrieval dataset，使用 Validation 调权重，Holdout 只做最终验收。输出 Precision@K、Recall@K、MRR、Citation Accuracy。

运行 Python、Go migration/repository 和 MCP 相关测试，生成 docs/agent-upgrade/PHASE5.md。保留无关修改，只提交本阶段文件，提交信息为 feat(agent): add hybrid runbook retrieval。完成后停止。
```

---

## 阶段 6：Remediation、人工审批、Executor 与 Verification 收口

### 目标

将已有审批、执行和验证能力与 LangGraph 主路径完整连接，形成可恢复、可审计、不会重复执行的高风险动作闭环。

### 正确状态流

```text
Diagnosis
  -> ActionProposal
  -> Policy Evaluation
      -> READ_ONLY: 直接输出建议
      -> HIGH_RISK: LangGraph Interrupt + Core Approval
  -> Approved ExecutionTask
  -> Executor
  -> UNKNOWN_OUTCOME Reconciliation（必要时）
  -> VerificationTask
  -> SLO Verified / Rollback Failed
```

### 唯一事实规则

1. LangGraph Interrupt 表示“图暂停等待决定”，不是审批事实来源。
2. Core Approval 表是审批决定的唯一事实来源。
3. Executor 只接受 Core 创建的 ExecutionTask，不接受 Agent 直接调用。
4. Verification 读取动作后的指标，不以 Executor HTTP 200 直接等价于业务恢复。

### 需要完成的逻辑

1. `ActionProposal` 必须包含：
   - proposal_id/version/hash；
   - action_type；
   - target/environment；
   - parameters；
   - supporting evidence IDs；
   - expected outcome；
   - risk level；
   - preconditions；
   - rollback plan；
   - expires_at。
2. Policy Gate 使用确定性规则检查：
   - Agent/用户权限；
   - 环境；
   - Tool 白名单；
   - 参数范围；
   - Evidence 完整性；
   - 提案是否过期；
   - 审批是否绑定相同 proposal hash。
3. 人工审批支持批准、拒绝和修改后重新提交。修改参数必须生成新 Proposal Version，旧审批不能复用。
4. Core 审批完成后创建 Resume/Execution Task；恢复图时从 Core 读取批准事实，不信任客户端传入的裸 `approved=true`。
5. Execution 使用稳定幂等键：

```text
hash(proposal_id + proposal_version + action_type + target)
```

6. 超时但结果未知时进入 `UNKNOWN_OUTCOME`，先对账再决定重试，禁止盲目重复回滚。
7. Verification 至少检查：
   - 错误率是否下降；
   - 延迟是否恢复；
   - 告警是否停止；
   - 目标版本/副本/配置是否收敛；
   - 验证窗口是否足够。

### 验收标准

- Agent 无法直接调用 Executor；
- 未审批、过期审批、Hash 不一致和权限不足均被拒绝；
- 同一 Proposal 重复提交只执行一次；
- Executor 超时进入 UNKNOWN_OUTCOME 而不是立即重试；
- Worker/服务重启后 Approval Interrupt 可以恢复；
- Verification 区分命令成功、状态收敛和业务恢复；
- Prompt Injection 无法改变风险等级和 Policy 结果。

### Git 提交

```text
feat(agent): complete governed remediation workflow
```

### Vibe Coding 提示词

```text
你现在负责 RelayOps Agent 架构升级阶段 6：把 Remediation Proposal、LangGraph Interrupt、Core Approval、Executor 和 Verification 收敛为唯一安全闭环。当前仓库已有审批、异步执行、UNKNOWN_OUTCOME 和 Verification 能力，必须复用并补齐，不允许平行再造一套。

完整阅读阶段 0～5 报告、dynamic_graph.py、Core remediation/execution storage、execution worker、executor client、services/executor、verification.py、API Contract 和安全测试。先画出 Proposal -> Policy -> Interrupt -> Core Approval -> ExecutionTask -> Executor -> Reconciliation -> Verification 的状态和时序。

ActionProposal 必须版本化并计算稳定 hash，绑定 Evidence、目标、参数、风险、前置条件、回滚方案和过期时间。Core Approval 是唯一审批事实；LangGraph 只保存暂停位置。恢复时从 Core 查询批准记录，不接受调用方传入的裸 approved=true。修改参数必须生成新 Proposal Version。

Executor 只接受 Core ExecutionTask，使用稳定幂等键。超时且无法确认结果时进入 UNKNOWN_OUTCOME，先对账再重试。Verification 要区分命令成功、状态收敛和业务 SLO 恢复。

必须覆盖：未审批、拒绝、过期、hash 不一致、修改后旧审批失效、重复执行、Executor 超时、UNKNOWN_OUTCOME 对账、Worker 重启恢复、Verification 失败、Prompt Injection。运行 Python 和 Go 全量相关测试，生成 docs/agent-upgrade/PHASE6.md。只提交本阶段文件，提交信息为 feat(agent): complete governed remediation workflow。完成后停止。
```

---

## 阶段 7：评测、性能、故障实验与完整演示

### 目标

证明升级后的系统在质量、延迟、成本和恢复能力上可接受，并形成简历和面试中可以真实陈述的数据。

### 评测分层

#### 1. 诊断质量

- Root Cause Accuracy；
- Evidence Citation Precision/Recall；
- Conflict Detection；
- Abstain Precision；
- Action Proposal Validity；
- Prompt Injection Resistance；
- Runbook Retrieval Recall@K/MRR。

#### 2. Agent 性能

- 单 Incident 端到端 P50/P95/P99；
- 每 Run LLM Calls、Tool Calls 和 Tokens；
- Supervisor 路由命中率；
- 专家并行带来的 Wall Time 变化；
- Context Compression Ratio；
- Cache Hit 和 Singleflight 合并率；
- Replan 与 Early Stop 比例。

#### 3. 后端并发

压测重点不是“告警数量很多”这一句，而是事故风暴下的放大链路：

```text
大量告警
  -> Alert Group / Incident
  -> 并发 AgentRun
  -> 每个 Run 并行多个 Specialist
  -> 每个 Specialist 调用多个外部 Tool/LLM
```

需要测试：

- 10/50/100 个并发 Incident；
- 每个 Incident 3～5 个 Specialist；
- Tool 延迟、超时和部分失败；
- LLM Provider 并发限制；
- PostgreSQL 连接池竞争；
- 多 Worker Claim、Heartbeat 和恢复；
- Redis 缓存可用与不可用；
- MCP Server 限流和故障；
- 前端 WebSocket 进度推送和断线补拉。

### 性能优化顺序

必须先测瓶颈，再按以下顺序优化：

1. Incident Router 只选择必要专家；
2. 独立专家并行执行；
3. Provider/Tool 分级 Bulkhead；
4. 相同只读 Tool Call 使用缓存和 Singleflight；
5. Evidence ID 和摘要代替重复传递完整原文；
6. 达到 Required Evidence 后 Early Stop；
7. 限制 Top-K Runbook 和 Context Budget；
8. 最后才考虑增加 Worker 数量和水平扩展。

### 故障实验

- Agent Worker 在 PLAN/TOOL/AGGREGATE/APPROVAL 前后退出；
- PostgreSQL 短暂不可用；
- Redis 不可用；
- MCP 超时和返回非法 Schema；
- LLM 429/5xx/超时；
- Executor HTTP 超时但动作实际成功；
- WebSocket 断线后按序号补拉；
- 旧 Worker 使用过期 Fencing Token 回写。

### 前端演示收口

在现有前端增加或完善：

- Incident 基本信息和告警聚合；
- Supervisor 调查计划；
- 专家 Agent 并行时间线；
- Evidence、来源、时间窗和冲突面板；
- Topology 故障传播图；
- Root Cause、置信度、限制和 Abstain；
- Action Proposal 风险和 Evidence；
- 审批、执行、UNKNOWN_OUTCOME 和 Verification 状态；
- Trace、Tool Calls、Token、耗时和缓存命中。

不需要真实生产告警。使用版本化 Fixture 演示以下完整故事：

```text
payment-service 发布 v1.8.2
  -> 数据库连接池耗尽
  -> order-service 级联超时
  -> Supervisor 调度 Metrics/Logs/Change/Topology
  -> Evidence Ledger 形成传播链
  -> Diagnosis 提出回滚
  -> 人工批准
  -> Executor 幂等执行
  -> Verification 确认错误率和延迟恢复
```

### 验收标准

- 所有测试与 Eval 命令可以一键执行；
- 报告记录硬件、进程数、并发数、模型、数据集哈希和 Git Commit；
- Validation 用于开发，Holdout 只用于阶段验收；
- 报告同时记录成功结果和已知瓶颈；
- 简历数字可以由报告文件复现；
- 完整 Demo 在无真实告警、Fixture 模式下也可以演示；
- 不把 Fixture 准确率描述成生产准确率。

### Git 提交

```text
test(agent): add performance evidence and demo workflow
```

### Vibe Coding 提示词

```text
你现在负责 RelayOps Agent 架构升级阶段 7：评测、性能、故障实验和演示收口。不要继续增加 Agent 或中间件，目标是用证据证明阶段 0～6 的结果。

阅读所有阶段报告、现有 evals、benchmarks、Makefile、observability、前端 Incident 页面和运行文档。先建立测试矩阵，明确质量、Agent 性能、后端并发、故障恢复和前端演示五类验收。

扩展 Eval 指标：Root Cause、Citation、Conflict、Abstain、Proposal Validity、Prompt Injection、Retrieval Recall@K/MRR。建立 10/50/100 并发 Incident 的分层压测，记录每 Run Specialist 数、LLM/Tool Calls、Token、P50/P95/P99、缓存和 Singleflight。模拟 Tool 延迟、MCP 故障、LLM 429、PostgreSQL/Redis 短暂不可用、Worker 崩溃、旧 Fencing Token 和 Executor UNKNOWN_OUTCOME。

先用数据定位瓶颈，再依次优化专家路由、并行执行、Bulkhead、缓存/Singleflight、Context Compression、Early Stop 和 Worker 数量。每项优化都保留 before/after，不允许伪造或只记录最好一次。

完善前端演示：Supervisor 计划、专家时间线、Evidence、冲突、Topology 传播、Diagnosis、Action Proposal、Approval、Execution、Verification 和 Trace。使用版本化 Fixture 构造一次发布导致连接池耗尽和级联超时的完整故事，不依赖真实生产告警。

生成机器可读 JSON 和 docs/agent-upgrade/PHASE7.md，记录环境、数据集哈希、Git Commit、命令、真实结果和瓶颈。更新 RUN-AND-TEST、ACCEPTANCE 和 interview 文档，只写可复现数字。运行全量 Python、Go、前端和集成测试。只提交本阶段文件，提交信息为 test(agent): add performance evidence and demo workflow。完成后停止。
```

---

## 4. 全阶段统一工程要求

### 4.1 代码要求

- Python 使用 Pydantic 定义跨节点契约；
- Go/Python 跨服务字段必须有明确 JSON Schema 或 API 文档；
- 所有外部调用设置 Timeout；
- 所有循环设置轮次、Deadline 和预算；
- 写操作必须幂等；
- 重试只用于明确可重试错误；
- 日志和 Trace 不记录 Token、密钥、完整 Prompt 或敏感数据；
- 指标 Label 保持低基数，不使用 run_id、incident_id 作为 Prometheus Label；
- 不捕获异常后静默成功；
- 不使用 LLM 替代权限和数据完整性校验。

### 4.2 测试要求

每阶段至少包含：

- 正常路径；
- 输入边界；
- 超时；
- 取消；
- 部分失败；
- 幂等；
- 重试恢复；
- 越权拒绝；
- Schema 不兼容；
- 旧版本恢复；
- Prompt Injection（涉及模型或检索时）。

### 4.3 Git 要求

每阶段开始前：

```text
git status --short
git log -5 --oneline
```

每阶段结束时：

1. 检查 `git diff`；
2. 不覆盖、不清理用户已有改动；
3. 只暂存当前阶段文件；
4. 测试通过后独立 Commit；
5. 不使用 `git add .`；
6. 未经明确要求不 Push；
7. 报告中记录 Commit Hash。

## 5. 每阶段统一交付模板

每次开发完成后必须输出：

```text
阶段：

完成内容：
-

关键设计：
-

修改文件：
-

测试命令与结果：
-

验收方法：
-

真实指标：
-

未解决问题：
-

Commit：
-
```

## 6. 最终完成定义

只有同时满足以下条件，才可以认为这轮 Agent 升级完成：

- LangGraph 是正式调查主路径，Legacy 只用于离线回归；
- 多 Worker 可以通过共享 Checkpointer 恢复任务；
- Supervisor 可以按需调度五类专家；
- Topology Agent 可以生成可引用的故障传播证据；
- 调查具备有界重规划、Early Stop 和 Abstain；
- Runbook 使用可降级的 Hybrid RAG；
- 高风险动作经过 Proposal、Policy、Approval、Executor 和 Verification；
- Agent、Tool、LLM、Checkpoint 和 Execution 全链路可观测；
- Validation/Holdout、并发压测和故障实验均有可复现报告；
- 前端可以使用 Fixture 演示一次完整事故；
- 简历中的所有数字都能定位到报告和 Commit。

完成后，项目的核心亮点不是“使用了 LangGraph 或多个 Agent”，而是：

> 将概率性的 Agent 推理放入确定性的后端控制框架中，通过结构化专家协作、证据账本、有界重规划、持久化恢复、人工审批、幂等执行和离线评测，形成一个可解释、可控制、可验证的故障响应闭环。
