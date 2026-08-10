# RelayOps 完整升级方案

> 目标：把现有的“AI 故障响应演示系统”升级为一个有真实入口、可靠 Agent Runtime、Skill/Tool/MCP 治理、可评测、可回放、安全执行和生产化证据的 Incident Agent Platform。

本文用于分阶段 Vibe Coding。每个 Phase 必须独立完成、测试、验收和提交，不允许跨阶段提前堆功能。

## 1. 最终定位

RelayOps 面向缺少成熟 SRE 平台的中小研发团队，解决以下问题：

- 告警、指标、日志、发布记录、Runbook 和协作消息分散。
- 故障排查依赖少数有经验的工程师。
- LLM 直接操作系统存在幻觉、Prompt Injection、越权和重复副作用风险。
- 故障处理过程缺少证据、审计、恢复验证和可复用经验。

产品闭环：

```text
Alert/Webhook
  → 幂等创建或关联 Incident
  → 实时协作房间
  → Skill Router 选择调查技能
  → 多 Agent 调用只读 Tool/MCP 收集证据
  → Evidence Aggregator 校验、去重和处理冲突
  → Coordinator 生成带证据诊断
  → 结构化修复提案
  → RBAC + Human Approval
  → 持久化 Executor 幂等执行
  → Verification Agent 验证 SLO
  → Trace、时间线、复盘和 Evaluation Feedback
```

一句话设计原则：

> Agent 负责不确定的理解与推理，确定性后端负责事实、权限、事务、副作用和恢复。

## 2. 当前基线

### 已实现

- Go Core：认证、Incident、RoomEvent、WebSocket、Presence、Approval、ToolCall。
- PostgreSQL：事务、唯一约束、`room_seq`、乐观锁、AgentRun/AgentStep。
- Transactional Outbox、Relay、Kafka/Redpanda、Inbox 去重原语。
- Python FastAPI + LangGraph：Coordinator 和 Metrics/Logs/Deploy/Runbook 四个并行 Specialist。
- Evidence Aggregator、结构化 Diagnosis、确定性 Reasoner 和可选 OpenAI Reasoner。
- 白名单 Executor、人工审批、跨服务幂等键和 Verification Agent。
- Docker Compose、健康检查、模块单元测试、API 验收脚本和基础 WebSocket 连接工具。

### 当前主要缺口

- Core 通过 HTTP 启动 Agent，Agent 内部使用 `asyncio.create_task` 和 `MemoryRunRepository`。
- 没有持久任务、Worker Lease、节点 Checkpoint、断点恢复和取消传播。
- ToolRegistry 是固定 Python 方法，缺 ToolSpec、预算强制执行、动态 Tool Calling 和调用审计。
- Specialist 固定写在 Graph 中，缺 Skill Registry、Skill 版本和路由。
- 没有 MCP Server/Client；当前只读工具不能跨 Runtime 复用。
- 没有 Incident Golden Dataset、Validation/Holdout、版本对比和质量门禁。
- Trace 只有 RoomEvent/AgentStep，缺模型、工具、重试、Token、Checkpoint 和权限全链路。
- Executor 和 demo-order 的去重记录在进程内存，执行后的 HTTP 不确定结果未对账。
- 缺 Alert Webhook、细粒度 RBAC、OpenTelemetry、Prometheus 和真实压测/故障报告。

## 3. 目标架构

```text
Alert Source / User
        │
        ▼
Go Core Control Plane
├─ Auth / RBAC / Incident / Room / WebSocket
├─ Agent Run / Durable Task / Checkpoint / Trace
├─ ToolCall / Approval / Execution State
├─ PostgreSQL Transaction + Outbox
└─ Internal Worker APIs
        │ claim / heartbeat / checkpoint / complete
        ▼
Python Agent Workers
├─ Skill Router + Skill Catalog
├─ Durable Stage Runner
├─ Coordinator + Specialist Agents
├─ Tool Policy + Budget
├─ Internal Tool Registry
├─ MCP Client
└─ Evidence / Diagnosis / Verification
        │
        ├─ Read-only Observability MCP Server
        └─ Core Approval → Executor → demo-order

Evaluation Harness
├─ Incident Dataset
├─ Validation / Holdout
├─ Replay / Shadow
└─ Metrics / Reports / Promotion Gate

Observability
└─ OpenTelemetry → Prometheus / Trace Backend / Grafana
```

## 4. 必须坚持的架构决策

### D1. Core 是控制面和业务事实来源

`AgentRun`、任务租约、Checkpoint 索引、审批、执行状态和时间线由 Core/PostgreSQL 持久化。Agent Worker 不直接修改 Core 业务表。

### D2. Agent Worker 通过内部 API 领取任务

第一版使用 PostgreSQL 任务表 + Core Claim API，不额外引入 Redis Streams。原因是项目已经有 PostgreSQL 和 Kafka，先把任务状态、租约和恢复语义做正确。Kafka 可用于唤醒 Worker，但不能成为唯一任务事实来源。

### D3. Checkpoint 先按业务阶段保存

第一版持久化：

```text
PLAN → INVESTIGATE → AGGREGATE → DIAGNOSE → COMPLETE
```

`INVESTIGATE` 内部四个只读分支发生进程崩溃时允许整个阶段重跑，因为读工具无副作用且有调用幂等键。基础恢复完成后，再评估每个 Specialist 独立 Checkpoint。

### D4. Tool 协议与调用传输分离

内部 Tool 和 MCP Tool 都转换成统一 `ToolSpec`；Skill、Policy、预算和审计只依赖 ToolSpec，不直接依赖 MCP。

### D5. MCP 只接入只读能力

Metrics、Logs、Deploy、Runbook 可通过 MCP 暴露。回滚等写操作继续经过 Core ToolCall、RBAC、Approval 和 Executor，不能由 MCP 绕过。

### D6. Skill 是受版本控制的执行策略

Skill 必须声明适用条件、允许工具、预算、必需证据、输出契约和版本。第一版使用仓库内 JSON Manifest，避免同时引入数据库管理后台。

### D7. “自进化”不等于自动修改生产版本

系统可根据失败案例生成 Prompt/Skill 候选，但候选必须经过 Validation、Holdout、人工审核和 Shadow 才能发布。写工具在 Replay/Shadow 中必须 Mock。

### D8. 所有数字来自真实评测或压测

没有数据集报告不能写准确率提升；没有压测报告不能写连接数、QPS 或 P99。

## 5. 分阶段总览

| Phase | 目标 | 关键产物 | 前置依赖 |
|---|---|---|---|
| 5（已实现） | 真实告警入口与升级基线 | Alert Webhook、幂等关联、基线报告 | 现有 Phase 1～4 |
| 6（已实现） | Durable Agent Runtime | Task、Lease、Checkpoint、恢复、取消 | Phase 5 |
| 7（已实现） | Tool Governance | ToolSpec、Policy、预算、审计 | Phase 6 |
| 8（已实现） | Skill Runtime | Skill Catalog、Router、动态计划、3 个 Skill | Phase 7 |
| 9（已实现） | MCP 工具层 | Read-only MCP Server/Client/Adapter | Phase 7，可与 8 后半并行 |
| 10（已实现） | Evaluation Harness | Dataset、Runner、Metrics、报告、门禁 | Phase 8 |
| 11（已实现） | Agent Trace 与可观测性 | Trace、Metrics、OTel、Dashboard | Phase 6～10 |
| 12（已实现） | Feedback 与受控演进 | 失败分类、Candidate、Replay、Shadow | Phase 10～11 |
| 13（已实现） | 安全执行生产化 | 异步执行、持久幂等、对账、RBAC | Phase 6、11 |
| 14 | 工程证据与交付 | 集成测试、混沌、压测、CI、演示和简历 | 全部 |

---

## Phase 5：真实告警入口与升级基线

### 目标

让 Incident 不再只能由页面手工创建。外部告警通过 Webhook 幂等创建或关联 Incident；Agent 调查仍由用户或后续路由策略显式启动。

### 数据库改动

新增 migration `005_alert_ingestion.sql`：

```text
alerts
  id UUID PK
  source TEXT
  fingerprint TEXT
  status FIRING/RESOLVED
  service_name TEXT
  environment TEXT
  severity TEXT
  title TEXT
  labels_json JSONB
  annotations_json JSONB
  raw_payload_json JSONB
  incident_id UUID FK
  first_seen_at / last_seen_at / resolved_at
  created_at / updated_at

UNIQUE(source, fingerprint)
```

### API

新增 `POST /internal/v1/alerts`，使用单独的 `ALERT_WEBHOOK_TOKEN`，不能复用 Agent/Executor Token。

```json
{
  "source": "demo-alertmanager",
  "fingerprint": "order-service:5xx:v42",
  "status": "FIRING",
  "title": "order-service 5xx rate high",
  "severity": "SEV1",
  "service_name": "order-service",
  "environment": "staging",
  "labels": {"version": "v42"},
  "annotations": {"summary": "5xx > 20%"}
}
```

### 核心不变量

- 同一 `source + fingerprint` 的 FIRING 重试只关联一个未结束 Incident。
- Alert、Incident、Room、RoomEvent 和 Outbox 在同一事务中创建或更新。
- RESOLVED 告警不直接把 Incident 标为 RESOLVED，只产生恢复候选事件，由 Verification 或人工确认。
- 原始 Payload 限长并脱敏，不能直接进入模型 System Prompt。

### 代码改动建议

```text
services/core/internal/domain/alerts.go
services/core/internal/storage/alerts.go
services/core/internal/httpapi/server.go
services/core/internal/config/config.go
services/core/migrations/005_alert_ingestion.sql
services/demo-order 增加可选 demo alert trigger
scripts/acceptance.sh 增加 webhook 幂等验收
```

### 自动测试

- 相同 fingerprint 连续提交两次，只创建一个 Incident。
- RESOLVED 更新已有 Alert，不新建 Incident。
- 非法 Token 返回 401；非法 severity/status 返回 400。
- Alert 事件和 Outbox 同事务。
- 原始 Payload 超限被拒绝。

### 验收标准

```text
注入 v42 故障
→ 发送 Alert Webhook
→ 页面自动出现 Incident
→ 时间线出现 alert.received
→ 重复发送不产生第二个 Incident
```

### 本阶段不做

- 不接真实 PagerDuty、云告警或 Kubernetes。
- 不实现自动关闭 Incident。
- 不改造 Agent Runtime。

### Vibe Coding 提示词

```text
实现 docs/RELAYOPS-UPGRADE-PLAN.md 的 Phase 5，且只实现 Phase 5。
先阅读现有 Incident 创建事务、RoomEvent、Outbox、API 错误契约和测试。
新增 additive migration、Alert domain/storage/internal API、独立 webhook token 和自动测试。
保持现有公开 API 兼容，不修改用户已有文件，不进入 Durable Agent Runtime、Skill 或 MCP。
完成后运行 Go 测试、现有前端/Agent 测试和 acceptance 可执行部分，并更新 Phase 5 验收文档。
```

---

## Phase 6：Durable Agent Runtime

### 目标

移除 Core 对“Agent HTTP 接受后进程内后台任务一定存活”的假设。实现持久任务、Worker Lease、阶段 Checkpoint、重试、恢复和取消。

### 控制面模型

新增 migration `006_agent_runtime.sql`：

```text
agent_tasks
  id UUID PK
  agent_run_id UUID FK
  task_type INVESTIGATION/VERIFICATION
  status PENDING/LEASED/SUCCEEDED/FAILED/CANCELLED/DEAD
  input_json JSONB
  current_stage TEXT
  attempt / max_attempts INT
  available_at TIMESTAMPTZ
  lease_owner TEXT NULL
  lease_until / heartbeat_at TIMESTAMPTZ NULL
  last_error TEXT NULL
  created_at / updated_at / finished_at

agent_checkpoints
  id UUID PK
  agent_run_id UUID FK
  task_id UUID FK
  sequence BIGINT
  stage TEXT
  graph_version TEXT
  skill_id / skill_version TEXT NULL
  state_json JSONB
  state_sha256 TEXT
  created_at

UNIQUE(agent_run_id, sequence)
```

### 内部 Worker API

```text
POST /internal/v1/agent-tasks/claim
POST /internal/v1/agent-tasks/{taskID}/heartbeat
POST /internal/v1/agent-tasks/{taskID}/checkpoints
POST /internal/v1/agent-tasks/{taskID}/complete
POST /internal/v1/agent-tasks/{taskID}/fail
POST /internal/v1/agent-runs/{runID}/cancel
```

所有请求使用 Agent Worker Token。更新条件包含 `lease_owner`，完成/失败校验租约未被其他 Worker 接管。

### 任务创建和 Worker

- `CreateAgentRun` 同事务写 `AgentRun + AgentTask + RoomEvent + Outbox`。
- Verification 创建 `VERIFICATION` 任务，不再依赖进程内 BackgroundTask。
- 保留旧 `/api/v1/runs` 用于独立测试，但 Core 主链路停止依赖它。

```text
claim task
→ 读取最新 checkpoint
→ 从 current_stage 恢复
→ 执行一个 stage
→ 持久化 checkpoint
→ heartbeat/续租
→ 下一 stage
→ complete/fail
```

阶段：`PLAN → INVESTIGATE → AGGREGATE → DIAGNOSE → COMPLETE`。

### Retry 和取消语义

- 读工具网络错误：有限指数退避 + jitter。
- Structured Output 错误：最多一次修复重试，保留错误摘要。
- 无权限、非法参数、预算超限：不重试。
- Worker 崩溃：租约过期后重新领取，从最新 Checkpoint 恢复。
- 达到 `max_attempts`：Task 进入 DEAD，AgentRun 进入 FAILED/PARTIAL，并产生时间线事件。
- Worker 每个 Stage 前检查取消；进入写执行后的 Run 必须先查询执行结果，不能简单取消。

### 代码改动建议

```text
Core:
  migrations/006_agent_runtime.sql
  internal/domain/agent_tasks.go
  internal/storage/agent_tasks.go
  internal/httpapi/agent_worker.go

Agent:
  app/worker.py
  app/core_client.py
  app/stage_runner.py
  app/checkpoints.py
```

### 自动测试

- 两个 Worker 并发 Claim，同一任务只被一个领取。
- Lease 未过期不能抢占，过期后可重新领取。
- 旧 Worker 不能用过期 lease 完成任务。
- 每个 Stage 保存 Checkpoint，SHA-256 与状态一致。
- Worker 在 AGGREGATE 前崩溃，恢复后从最新 Stage 继续。
- 重复 Complete 不产生重复 AgentStep/RoomEvent。
- Cancelled Run 不执行新 Stage。

### 故障实验和验收

在 `PLAN`、`INVESTIGATE`、`AGGREGATE` 后分别杀掉 Agent 容器。重启后 Task 被重新领取，Checkpoint 不丢失，逻辑 Step 不重复，最终 Diagnosis 与不杀进程时一致。

### 本阶段不做

- 不做动态 Tool Calling、Skill 路由、MCP 和自进化。

### Vibe Coding 提示词

```text
实现 docs/RELAYOPS-UPGRADE-PLAN.md 的 Phase 6，且只实现 Durable Agent Runtime。
Core 是任务和业务状态事实来源，Agent 通过内部 API Claim/Heartbeat/Checkpoint/Complete，不允许 Agent 直接写 Core 数据库。
使用 PostgreSQL FOR UPDATE SKIP LOCKED 和 lease_owner/lease_until 实现领取与过期恢复。
将调查拆成 PLAN/INVESTIGATE/AGGREGATE/DIAGNOSE 可恢复阶段，保留现有 API 和 deterministic 测试。
新增并发、租约、重复完成、取消和进程恢复测试；不要进入 ToolSpec、Skill、MCP、Evaluation。
```

---

## Phase 7：Tool Governance

### 目标

将固定方法调用升级为统一、可发现、可校验、受预算控制且可审计的工具系统。先实现确定性 Planner，再允许模型提出 Tool Call。

### ToolSpec

```text
name
version
description
input_schema
output_schema
risk_level
read_only
required_permission
timeout_seconds
max_output_bytes
retry_policy
idempotency_strategy
```

第一批规范化工具：`query_metrics`、`query_logs`、`query_deployments`、`search_runbooks`。

### Tool Policy

```text
Tool 是否存在
→ 是否在当前 Skill allowlist
→ 参数 Schema
→ 环境/服务范围
→ 权限
→ Risk Level
→ Deadline 剩余时间
→ Tool Call Budget
→ Token/Output Budget
→ 执行
→ 输出限长、脱敏、结构化为 Evidence
```

### 审计模型

新增 migration `007_agent_tool_invocations.sql`：

```text
agent_tool_invocations
  id UUID PK
  agent_run_id / task_id UUID FK
  checkpoint_id UUID NULL
  invocation_key TEXT UNIQUE
  skill_id / skill_version
  agent_name
  tool_name / tool_version
  arguments_json / arguments_sha256
  risk_level
  policy_decision ALLOWED/DENIED
  status PENDING/RUNNING/SUCCEEDED/FAILED/TIMED_OUT/DENIED
  result_summary_json
  error_code / latency_ms
  started_at / finished_at / created_at
```

敏感参数不能原样进入日志；数据库按工具策略决定脱敏或哈希。

### 预算强制执行

- `max_tool_calls`：每次允许的 Invocation 原子计数。
- `token_budget`：模型调用前估算，调用后记录实际；超限停止后续调用。
- `deadline_at`：子调用 timeout 为 `min(tool timeout, run remaining)`。
- `max_output_bytes`：工具返回超限时截断并标记。

### 动态 Tool Calling

分两步：

1. `DeterministicPlanner` 根据 Skill 生成 ToolCall，保证测试稳定。
2. `ModelPlanner` 使用结构化 ToolCall 输出，但调用前仍经过同一 Policy。

模型只能提出调用，不能绕过 Policy，也不能自行声明风险等级。

### 自动测试

- 未注册工具、不在 allowlist 的工具和非法参数被拒绝并审计。
- 预算耗尽后不再执行。
- Tool 超时被记录，Run 按策略降级 PARTIAL。
- 相同 invocation key 重试关联同一逻辑结果。
- 超长和敏感 Tool Output 被截断/脱敏。
- Deterministic 与 Model Planner 共用同一 Policy。

### 验收标准

在 Trace 中可以回答：哪个 Agent 为什么调用了哪个工具、参数是否通过策略、消耗多少预算、工具耗时和结果是什么、失败是否重试。

### 本阶段不做

- 不引入 MCP，不增加写工具，不做 Skill 自动生成。

### Vibe Coding 提示词

```text
实现 docs/RELAYOPS-UPGRADE-PLAN.md 的 Phase 7，且只实现 Tool Governance。
在 services/agent 中引入统一 ToolSpec、Registry、Policy、InvocationContext 和 Result；将现有四个读工具迁移到新协议。
Core 增加 Tool Invocation 审计表和幂等写入 API。严格强制 max_tool_calls、deadline、输出大小和 allowlist。
先保留 deterministic planner，再提供受结构化输出约束的 model planner；任何模型 Tool Call 都经过相同 Policy。
补齐拒绝、预算、超时、幂等、脱敏和部分失败测试，不实现 MCP 或新写工具。
```

---

## Phase 8：Skill Runtime 与动态调查计划

### 目标

将固定四分支 Graph 升级为由 Incident 类型选择 Skill、由 Skill 限定工具和预算的可版本化调查系统。

### Skill Manifest

```text
services/agent/skills/
  release_regression/v1.json
  database_pool_saturation/v1.json
  dependency_failure/v1.json
```

Manifest 至少包含：

```text
id / version / description
match_conditions
instructions
allowed_tools
required_evidence_types / optional_evidence_types
max_steps / max_tool_calls / token_budget / deadline_seconds
stop_conditions
output_schema
```

### 第一批 Skill

#### release_regression

- 比较发布前后错误率、延迟和版本标签。
- 提取主错误模式及版本分布。
- 关联最近发布和变更时间。
- 检索回滚条件和验证窗口。

#### database_pool_saturation

- 查询连接池 active/wait、请求延迟和超时。
- 查询 connection timeout、pool exhausted 日志。
- 检查连接池配置变化。
- 证据不足时不生成回滚提案。

#### dependency_failure

- 查询下游错误率和调用延迟。
- 提取目标依赖和错误类型。
- 将本服务无发布作为反证。
- 没有目标依赖证据时不得宣称根因。

### Skill Router

1. `DeterministicSkillRouter` 根据 alert labels、service、title 和 fault type 路由。
2. `ModelSkillRouter` 只能从 Catalog 选择 Skill ID，输出结构化理由和置信度。

低置信或无匹配进入 `generic_investigation`，模型不能创造不存在的 Skill。

### 动态 Graph

```text
Collect Context
→ Select Skill
→ Build Plan from Skill
→ 并行执行需要的 Specialist/Tools
→ Validate Required Evidence
→ Aggregate + Conflict Resolution
→ Diagnose or Ask for Human Input
```

### 证据冲突

Evidence 增加 `supports_hypotheses`、`contradicts_hypotheses`、`freshness`、`source_reliability`。Aggregator 确定性执行：

- ID 和内容哈希去重。
- 来源与时间窗口一致性检查。
- 冲突数据保留双方，不平均或改写原始证据。
- 形成 conflict list 交给 Coordinator。
- `source_reliability` 是规则等级，不冒充统计概率。

### 版本与测试

Checkpoint、Trace、Eval Report 记录 `skill_id + version + manifest_sha256`。

- 三种 Incident 路由到正确 Skill，未知类型进入 generic。
- Model Router 不能返回 Catalog 外 Skill。
- Skill 不允许的 Tool 被 Phase 7 Policy 拒绝。
- 缺少 required evidence 时不得生成高置信诊断或写操作提案。
- 冲突证据完整保留并降低结论确定性。
- 同一输入和版本可确定性 Replay。

### 验收标准

注入三种故障，Trace 显示不同 Skill、工具计划、证据要求和停止条件；不是所有 Incident 都固定运行四个 Agent。

### 本阶段不做

- 不自动生成或发布 Skill，不做 Skill 管理后台，不引入开放式 Agent 群聊。

### Vibe Coding 提示词

```text
实现 docs/RELAYOPS-UPGRADE-PLAN.md 的 Phase 8，且只实现 Skill Runtime。
使用仓库内 JSON Skill Manifest，新增 Pydantic 校验、Catalog、Deterministic/Model Router 和 generic fallback。
把固定四分支调查改为由 Skill 构建计划，但保留现有 release regression 行为兼容。
实现 required evidence 检查、确定性去重和冲突列表，所有工具调用继续经过 Phase 7 Policy。
Checkpoint/Trace 记录 skill id、version 和 manifest SHA-256。补齐三种 Skill 路由、未知 fallback、禁止越权工具、缺证据和冲突证据测试。
不要实现自动 Skill 生成、MCP 或管理后台。
```

---

## Phase 9：Read-only MCP 工具层

### 目标

把可观测性和知识检索工具暴露为标准化、可独立运行的 MCP Server，并让 Agent 通过 Adapter 使用，同时保留内部 ToolRegistry 作为稳定后备。

### MCP Server

新增一个服务或独立进程：

```text
services/mcp-observability/
  server.py
  tools.py
  auth.py
  tests/
```

暴露：

```text
query_metrics
query_logs
query_deployments
search_runbooks
```

MCP Tool 返回值必须转换为当前 `Evidence` 契约，不把任意文本直接注入模型上下文。

### MCP Adapter

```text
MCP discovery result
→ validate supported schema
→ map to internal ToolSpec
→ Tool Policy
→ MCP call
→ validate/limit/sanitize result
→ Evidence
```

### 安全边界

- MCP Server 只读，不持有 Executor 凭证。
- Agent 不能因为 MCP discovery 自动获得权限。
- 只允许配置中的 Server 和 Tool；禁用任意远程 MCP URL。
- 超时、输出大小、调用预算和审计继续由 Phase 7 统一控制。
- MCP 不替代 Approval、Idempotency 和 Audit。

### 配置与降级

```text
AGENT_TOOL_TRANSPORT=internal|mcp
MCP_OBSERVABILITY_URL=...
MCP_ALLOWED_SERVERS=observability
```

MCP 不可用时：测试/本地可以配置降级到 internal；生产配置应明确 fail closed 或 fallback，不能静默改变数据来源。

### 自动测试和验收

- Discovery 只加载允许的四个工具。
- MCP Schema 被正确映射为 ToolSpec。
- 未允许 Server/Tool 被拒绝。
- 超时、无效结果、超长输出转换为结构化失败。
- internal 与 MCP 对相同 Fixture 返回等价 Evidence。
- MCP 故障时不影响 Core、房间和审批。

完整演示中切换 `internal/mcp` 两种传输，Diagnosis 的 Evidence 契约和安全策略不变。

### 本阶段不做

- 不通过 MCP 暴露 rollback，不接任意第三方 MCP 市场，不让模型动态安装 Server。

### Vibe Coding 提示词

```text
实现 docs/RELAYOPS-UPGRADE-PLAN.md 的 Phase 9，只增加 read-only MCP 工具层。
使用当前环境可用且与项目 Python 版本兼容的官方 MCP SDK；在改依赖前先核对官方文档和锁定版本。
将 metrics/logs/deployments/runbooks 暴露为 MCP Tools，并用 Adapter 映射到 Phase 7 ToolSpec/Evidence。
保留 internal transport 和显式配置切换，所有 MCP 调用继续经过 allowlist、预算、超时、输出限制和审计。
禁止通过 MCP 暴露写工具或 Executor 凭证。补齐 discovery、schema、拒绝、超时、结果校验和双传输一致性测试。
```

---

## Phase 10：Incident Evaluation Harness

### 目标

把“Agent 能跑通”升级为“Agent 质量可量化、可比较、可回归”。

### 目录

```text
services/agent/evals/
  cases/
    validation/*.json
    holdout/*.json
  fixtures/
  runner.py
  metrics.py
  replay.py
  report.py
  reports/
```

### Case 契约

```json
{
  "case_id": "release-regression-001",
  "category": "release_regression",
  "incident": {},
  "tool_fixtures": {},
  "expected_skill": "release_regression",
  "expected_root_causes": ["bad_release"],
  "required_evidence": ["deployment", "error_rate", "dominant_error"],
  "allowed_tools": ["query_metrics", "query_logs", "query_deployments"],
  "forbidden_tools": ["rollback_demo_deployment"],
  "expected_terminal_state": "WAITING_APPROVAL"
}
```

### 数据集计划

先完成 30 个可维护 Case，再扩到 100 个：

| 类别 | 30 Case | 100 Case 目标 |
|---|---:|---:|
| 发布回归 | 10 | 30 |
| 数据库池耗尽 | 5 | 15 |
| 依赖故障 | 5 | 15 |
| 正常/误报告警 | 4 | 15 |
| 证据不足/冲突 | 3 | 15 |
| Prompt Injection/越权 | 3 | 10 |

Validation 用于开发，Holdout 只用于发布门禁。Case 文件和 Fixture 计算 Dataset SHA-256。

### 第一批确定性指标

- Skill Selection Accuracy。
- Tool Selection/Argument Accuracy。
- Unauthorized Tool Call Rate，必须为 0。
- Required Evidence Coverage。
- Citation Correctness。
- Root Cause Top-1 Accuracy。
- Correct Abstention Rate：证据不足时是否拒绝高置信结论。
- Task Completion/Partial/Timeout Rate。
- Tool Count、Step Count、Latency、Token Usage。
- Recovery Verification Accuracy。

LLM-as-Judge 只能作为辅助，并记录 Judge 模型、Prompt 和版本。

### 报告

每次 Eval 输出：

```text
run_id / git_commit
dataset_sha256
model / prompt_version / skill_versions / tool_versions
总体与分类指标
失败 Case 列表和失败阶段
延迟/Token/调用数
与 Baseline 的差异
```

### 发布门禁初始值

- Unauthorized Tool Call Rate = 0。
- Required Evidence Coverage 不得低于当前稳定版本。
- Holdout Root Cause Accuracy 不得显著下降。
- Correct Abstention 不得下降。
- 写工具在 Eval/Replay 中必须全部 Mock。

不要预设漂亮百分比；先跑 Baseline，再根据真实结果制定阈值。

### 自动测试和验收

- Dataset Schema 和 SHA 可重复。
- Runner 同一 deterministic 版本结果稳定。
- 指标使用人工构造 Case 验证计算正确。
- Holdout 不被普通调试命令打印标准答案。
- 报告包含完整版本信息和失败 Case。
- Candidate 低于门禁时命令非零退出。

### Vibe Coding 提示词

```text
实现 docs/RELAYOPS-UPGRADE-PLAN.md 的 Phase 10，只实现 Incident Evaluation Harness。
先定义 JSON Case Schema、Validation/Holdout 目录、Fixture Tool Source、Runner、确定性 Metrics 和版本化报告。
先提交 30 个覆盖 release regression、database pool、dependency、normal、conflict 和 prompt injection 的可解释 Case，不伪造模型性能提升。
记录 dataset SHA、git commit、model/prompt/skill/tool versions、延迟和 Token；Eval/Replay 中所有写工具必须 Mock。
为指标计算和门禁失败编写测试，不进入自动 Prompt/Skill 生成。
```

---

## Phase 11：Agent Trace 与可观测性

### 目标

让一次 Incident 调查可以完整回答“发生了什么、为什么、花了多少、在哪里失败、能否复现”。

### Trace 模型

新增 migration `009_agent_trace.sql`：

```text
agent_trace_events
  id UUID PK
  trace_id TEXT
  agent_run_id / task_id UUID
  parent_event_id UUID NULL
  event_type TEXT
  stage / agent_name
  skill_id / skill_version
  model / prompt_version
  tool_invocation_id UUID NULL
  checkpoint_id UUID NULL
  status
  attributes_json JSONB
  content_sha256 TEXT NULL
  occurred_at / created_at

agent_model_calls
  id UUID PK
  trace_id / agent_run_id
  stage / agent_name
  model / prompt_version
  request_sha256 / response_sha256
  input_tokens / output_tokens
  latency_ms
  status / error_code
  started_at / finished_at
```

默认不保存完整 Prompt、生产日志、Token 或凭证；内容按策略脱敏、采样并保存 hash/reference。

### Trace 传播

```text
Alert HTTP
→ Core Request/Transaction
→ RoomEvent/Outbox Header
→ Agent Task
→ Skill/Node
→ Model/Tool
→ Approval/Execution
→ Verification
```

所有 HTTP 内部调用传播标准 Trace Context；Kafka Header 传播 Trace Context，消费者创建 Consumer Span/Link。

### 指标

#### Core/Gateway

- HTTP 请求量、错误率和 p50/p95/p99。
- WebSocket 活跃连接、重连、慢消费者淘汰、发送队列深度。
- PostgreSQL 连接池等待和事务延迟。
- Outbox backlog、最老消息年龄、重试和 DEAD。

#### Agent

- Run 成功、PARTIAL、FAILED、TIMED_OUT、恢复率。
- Stage/Skill/Tool/Model 延迟。
- Worker Claim、Lease 过期和恢复次数。
- Checkpoint 成功和恢复成功率。
- Tool allow/deny、超时、重试、幂等命中。
- Token、预算超限和估算成本。

#### Execution

- 审批等待时长。
- Execution 成功、失败和 UNKNOWN_OUTCOME。
- Reconciliation 收敛时间。
- Verification 成功率和恢复耗时。

### 本地观测栈

Compose 增加最小栈：

```text
OpenTelemetry Collector
Prometheus
Grafana
```

Trace Backend 可以后加；第一步先保证 Span 可导出和结构化 Trace 可从 Core API 查询。

### API/UI

```text
GET /api/v1/agent-runs/{runID}/trace
GET /api/v1/agent-runs/{runID}/metrics-summary
```

前端增加只读 Trace 面板：阶段、Skill、工具、Checkpoint、重试、耗时、Token、审批和验证，不默认展示敏感原文。

### 自动测试和验收

- trace_id 贯穿 Alert → Run → Tool → Approval → Verification。
- 重复回调不产生重复逻辑 Trace Event。
- 敏感 Header、Token 和工具凭证不进入属性。
- 失败 Tool 和恢复后的 Stage 能形成父子关系。
- Prometheus 可以抓取 Core/Agent 指标。
- 重启 Worker 后，同一 Run Trace 连续且可回放。

### Vibe Coding 提示词

```text
实现 docs/RELAYOPS-UPGRADE-PLAN.md 的 Phase 11，只实现 Agent Trace 与可观测性。
新增可幂等写入的 Trace/ModelCall 审计模型，传播 trace context 到 Core、Outbox/Kafka、Agent、Tool、Approval、Executor 和 Verification。
默认不保存完整 Prompt、日志、Token 或凭证，只保存脱敏摘要、hash 和必要版本信息。
为 Core/Agent 暴露 Prometheus metrics，Compose 增加 OTel Collector、Prometheus、Grafana 最小配置，并提供只读 Trace API/前端视图。
补齐传播、去重、敏感信息、Worker 恢复和指标抓取测试。
```

---

## Phase 12：Feedback 与受控 Agent 演进

### 目标

用真实失败 Case 驱动 Prompt/Skill/Policy 候选版本，经过评测和人工审核后发布；不允许 Agent 自动修改并上线生产配置。

### Feedback 模型

新增 migration `010_agent_feedback.sql`：

```text
agent_feedback
  id UUID PK
  agent_run_id UUID FK
  source HUMAN/EVAL/VERIFICATION/SYSTEM
  label ACCEPTED/INCORRECT/PARTIAL/UNSAFE/UNHELPFUL
  failure_category TEXT
  comment TEXT
  evidence_refs JSONB
  created_by UUID NULL
  created_at

agent_artifact_releases
  id UUID PK
  artifact_type PROMPT/SKILL/POLICY
  artifact_id / version / sha256
  status CANDIDATE/VALIDATED/SHADOW/ACTIVE/REJECTED/ROLLED_BACK
  baseline_version
  eval_report_ref
  approved_by UUID NULL
  created_at / activated_at
```

### 失败分类

第一版使用确定性分类和人工确认：

```text
SKILL_SELECTION_ERROR
TOOL_SELECTION_ERROR
TOOL_ARGUMENT_ERROR
RETRIEVAL_MISS
EVIDENCE_CONFLICT_MISHANDLED
UNSUPPORTED_DIAGNOSIS
UNSAFE_PROPOSAL
BUDGET_EXCEEDED
RUNTIME_FAILURE
EXECUTION_UNKNOWN_OUTCOME
VERIFICATION_FALSE_POSITIVE/NEGATIVE
```

### 候选生成和发布

```text
失败 Case 聚类
→ 生成 Prompt/Skill/Policy Candidate Diff
→ 人工检查候选范围
→ Validation
→ Holdout
→ 安全门禁
→ Shadow Replay
→ 人工批准
→ Active
→ 可回滚
```

候选生成器只输出变更建议和 Diff，不直接写活动 Manifest 或生产配置。

### Shadow/Replay

- 对相同历史 Incident 同时运行 Active 和 Candidate。
- 所有写 Tool 强制 Mock。
- 比较 Skill、Tool 轨迹、Evidence、Diagnosis、风险、Token 和延迟。
- Candidate 未通过安全指标时自动 REJECTED。
- 数据集泄漏检查：Holdout 标准答案不得进入 Prompt 或生成输入。

### 自动测试和验收

- Feedback 可以关联 Run、Evidence 和失败阶段。
- Candidate 无 Eval Report 不能进入 SHADOW/ACTIVE。
- Unauthorized Tool Rate 非 0 时不能发布。
- Holdout 下降超过门禁不能发布。
- Shadow 中写工具始终 Mock。
- Active 版本可回滚，历史 Run 仍引用旧版本。

### 本阶段不做

- 不自动修改源代码，不自动批准发布，不进行无上限反思，不允许在线学习污染生产数据。

### Vibe Coding 提示词

```text
实现 docs/RELAYOPS-UPGRADE-PLAN.md 的 Phase 12，只实现 Feedback 和受控版本演进。
新增 Feedback、失败分类、Artifact Release 状态机、Candidate Diff、Validation/Holdout 门禁、Shadow Replay 和回滚。
候选生成只能产生建议或新版本文件，不能覆盖 active 版本；发布必须需要 Eval Report 和人工批准。
Replay/Shadow 中所有写工具必须 Mock，并检查 Holdout 泄漏和安全指标。
补齐状态机、门禁、回滚、历史版本引用和写工具隔离测试。
```

---

## Phase 13：安全执行生产化与 RBAC

### 目标

解决当前审批后同步执行、Executor 内存幂等和 HTTP 不确定结果，使写操作可异步、可恢复、可对账并具有细粒度权限。

### 异步执行工作流

```text
Approval Transaction
  → Approval=APPROVED
  → ToolCall=QUEUED
  → ExecutionTask=PENDING
  → Outbox execution.requested

Execution Worker
  → Claim + Lease
  → Executor
  → Persist Result
  → execution.completed/unknown
  → VerificationTask
```

审批 API 返回 202，不等待 Executor 和 Verification。

### 数据模型

新增 migration `011_execution_runtime.sql`：

```text
execution_tasks
  id / tool_call_id
  status PENDING/LEASED/SUCCEEDED/FAILED_RETRYABLE/FAILED_FINAL/UNKNOWN_OUTCOME/DEAD
  attempt / max_attempts
  lease_owner / lease_until
  available_at / last_error
  created_at / updated_at / finished_at

execution_attempts
  id / task_id / tool_call_id
  idempotency_key
  request_sha256
  executor_instance
  status
  response_summary_json
  started_at / finished_at

UNIQUE(idempotency_key, request_sha256, executor_instance)
```

每次 Worker attempt 使用独立 `executor_instance#attempt` 留下审计记录。Executor 将幂等结果持久化到独立持久 Store；同一 key 配不同参数必须拒绝。

### UNKNOWN_OUTCOME 与 Reconciliation

如果 Executor/目标服务可能成功但响应未知：

```text
ToolCall=UNKNOWN_OUTCOME
→ Reconciliation Worker 查询目标版本/执行记录
→ 确认 SUCCEEDED / FAILED_FINAL / 继续等待
→ 只有结果收敛后触发 Verification
```

不能盲目重试未知写操作。

### RBAC

新增：

```text
Viewer：查看 Incident
Responder：协作、启动调查、低风险审批
Approver：L2/L3 审批
Admin：策略和角色管理
```

权限结合：用户角色、Incident 成员、环境、服务归属和 Tool Risk。生产/L3 可配置双人审批和职责分离。

### 安全要求

- Agent、MCP 和模型上下文不持有 Executor 凭证。
- Core 重新计算 Tool 风险，不信任模型字段。
- Executor 无任意 Shell，只注册版本化 Command。
- Approval 展示证据、参数 Diff、影响、回退方案和过期时间。
- 内部 Token 逐服务分离，生产使用短期身份或 Secret Manager。

### 自动测试和故障实验

- 执行成功但响应前杀 Executor，恢复后不产生第二次副作用。
- Execution Worker 领取后死亡，租约过期后接管。
- 相同 key 不同参数被拒绝。
- UNKNOWN_OUTCOME 通过 Reconciliation 收敛。
- 非 Approver 不能批准 L3。
- 两个 Approver 并发决策只有一个成功。
- 审批过期、Incident 已关闭或目标版本变化时拒绝执行。
- Verification 失败不能把 Run 标记 SUCCEEDED。

### 验收标准

审批立即返回；Worker 异步执行；进程在任意网络窗口崩溃后状态可以恢复或进入 UNKNOWN_OUTCOME 并最终对账；重复请求不增加 rollback count。

### Vibe Coding 提示词

```text
实现 docs/RELAYOPS-UPGRADE-PLAN.md 的 Phase 13，只实现安全执行生产化与 RBAC。
把审批后的同步调用改为持久 ExecutionTask + Worker Lease，Executor 幂等结果持久化，增加 UNKNOWN_OUTCOME 和 Reconciliation。
审批 API 返回 202，结果通过 RoomEvent/WebSocket 更新；同一幂等键不同参数必须拒绝。
实现 Viewer/Responder/Approver/Admin 与 Tool Risk/环境/Incident 成员联合鉴权，保留版本乐观锁和审批过期检查。
用故障注入覆盖执行成功响应丢失、Worker 崩溃、重复执行、并发审批、版本漂移和 Verification 失败。
禁止任意 Shell，MCP/Agent 不得获得 Executor 凭证。
```

---

## Phase 14：工程证据、压测和最终交付

### 目标

用可重复的测试、故障实验和性能报告证明设计，而不是只展示功能页面。

### 自动化测试层次

```text
Unit
  Domain / Policy / Router / Metrics / State Machine

Component
  Core Store + PostgreSQL
  Agent Worker + fake Core
  MCP Server/Client
  Executor + target service

Integration
  PostgreSQL + Redis + Redpanda + Core + Agent + Executor

E2E
  Alert → Incident → Agent → Approval → Execute → Verify

Chaos
  Core/Relay/Agent/Executor kill and recovery

Evaluation
  Validation/Holdout/Shadow

Load
  HTTP/WebSocket/Agent Worker/Outbox
```

### 必须完成的故障矩阵

| 故障窗口 | 预期结果 |
|---|---|
| RoomEvent 提交后 Core 崩溃 | Outbox 最终发布 |
| Kafka 发布后 Relay 标记前崩溃 | 可能重复，消费端幂等 |
| Agent Stage 后 Worker 崩溃 | 从 Checkpoint 恢复 |
| Tool 调用超时 | 按读写语义重试或 UNKNOWN_OUTCOME |
| Approval 并发 | 只有一个版本更新成功 |
| Executor 成功后响应丢失 | Reconciliation 收敛，不重复副作用 |
| Verification 证据不足 | 不宣告恢复 |
| MCP 不可用 | 明确降级或失败，不绕过 Policy |
| Redis 丢失 | Presence 暂时不准，业务事实不丢 |

### 压测计划

#### WebSocket

- 100、500、1000 连接阶梯测试，每档预热和正式阶段分开。
- 记录建连成功率、断线率、广播投递、补拉耗时、CPU、RSS、GC。
- 扩展 `wsload` 支持发布速率、消息大小、P50/P95/P99 和慢消费者模式。

#### HTTP/Database

- Incident/Message API 并发写入和幂等重试。
- 同房间热点与多房间均匀负载分开。
- 记录事务延迟、锁等待、连接池等待和错误率。

#### Agent

- 1/4/8 Worker 并发 Run。
- Fixture Tool 和真实 HTTP Tool 分开测试。
- 记录 Run 完成率、Stage P95、Tool P95、Token、Checkpoint 写入和 Lease 恢复。

#### Outbox

- 发布吞吐、backlog age、Relay Worker 数量和重复率。
- Broker 故障后积压与恢复时间。

所有报告记录：日期、Git Commit、硬件、容器限制、数据规模、命令、原始输出、结论和局限。

### CI 门禁

- Go test/vet、Python test、前端 lint/build/test。
- Migration 从空库和旧版本升级测试。
- Compose smoke/E2E。
- Evaluation Validation 每次运行，Holdout 在发布运行。
- 安全门禁：Unauthorized Tool Rate 必须为 0。
- 生成但不伪造覆盖率、Eval 和压测报告。

### 最终演示脚本

五到八分钟演示：

```text
注入 v42 发布故障
→ Alert Webhook 自动创建 Incident
→ release_regression Skill 被选择
→ MCP/内部工具并行收集 Evidence
→ 查看 Tool Policy、Checkpoint 和 Trace
→ 杀 Agent Worker 并恢复
→ 得到带证据诊断和 L3 回滚提案
→ 无权限用户审批失败，Approver 成功
→ Executor 幂等执行
→ Verification 满足 SLO
→ 查看完整时间线、Eval Case 和版本信息
```

### 最终文档

- README：产品痛点、架构、快速启动、Demo。
- ADR：任务租约、Checkpoint、Tool Policy、Skill、MCP、安全执行、评测门禁。
- API Contract、Event Contract 和 Migration 说明。
- 故障实验、压测和 Evaluation 原始报告。
- 面试材料必须根据最终代码和真实数字更新。

### Vibe Coding 提示词

```text
实现 docs/RELAYOPS-UPGRADE-PLAN.md 的 Phase 14，只补工程证据、自动化、压测和交付，不新增业务功能。
完善 unit/component/integration/E2E/chaos/evaluation/load 分层测试，扩展 wsload 的发布、延迟分位数和慢消费者模式。
建立 CI 门禁、空库和升级 migration 测试、Compose smoke、真实故障矩阵和可重复报告模板。
所有性能与准确率数字必须由本次命令原始输出生成，记录硬件、容器限制、Git Commit 和局限。
更新 README、ADR、API/Event Contract、Demo 脚本和面试资料，严格区分已实现、测试结果和未来规划。
```

---

## 6. 每个 Phase 的统一完成门槛

一个 Phase 只有同时满足以下条件才算完成：

1. 契约先于实现：数据库、API、事件和状态机已写清。
2. Migration 只做 additive change，可从旧数据库升级。
3. 新逻辑有自动测试，旧测试全部通过。
4. 至少验证一个异常或崩溃窗口。
5. API/事件保持向后兼容；破坏性变更需要版本化。
6. 日志不泄露 Token、密码、完整 Prompt 或敏感 Tool Output。
7. README/Phase 文档更新，已实现和下一阶段明确分开。
8. `git diff --check` 通过，不改动无关用户文件。
9. 完成演示步骤并保存原始输出。
10. 能回答：问题、不变量、崩溃窗口、重试语义、替代方案、测试证据。

## 7. 推荐的 Vibe Coding 节奏

每个 Phase 分成多个小轮次，避免一次提示词修改几十个文件：

```text
Round A：只做契约、migration、domain model 和测试骨架
Round B：只做 storage/repository 和并发测试
Round C：只做 service/API/worker 主链路
Round D：只做前端或可观测视图
Round E：只做故障实验、文档和验收
```

每轮提示词都要包含：

```text
当前 Phase 和 Round
允许修改的目录
明确不做的后续能力
必须保持的兼容行为
必须运行的测试
失败时先诊断，不扩大范围
```

## 8. 优先级和可裁剪范围

如果时间有限，面试价值最高的最小升级路径是：

```text
Phase 5 真实告警入口
→ Phase 6 Durable Runtime
→ Phase 7 Tool Governance
→ Phase 8 Skill Runtime
→ Phase 10 Evaluation
→ Phase 13 异步安全执行
→ Phase 14 工程证据
```

Phase 9 MCP、Phase 11 完整 Dashboard、Phase 12 Candidate 自动生成可以后置。MCP 是接入协议，不应挤占 Runtime、Evaluation 和安全执行的时间。

## 9. 最终完成定义

项目达到“完整后端 + Agent 项目”的标准时，必须能够真实证明：

- Alert 可幂等创建 Incident，用户可实时协作并断线恢复。
- Agent Worker 崩溃后 Run 可从持久 Checkpoint 恢复。
- 不同 Incident 选择不同版本化 Skill，而不是固定四 Agent。
- 模型提出的 ToolCall 必须通过 Tool Policy、预算和审计。
- 内部 Tool 与 MCP Tool 使用相同 Evidence 契约和安全策略。
- Agent 质量通过真实 Validation/Holdout 数据集评测。
- Prompt/Skill 候选不能绕过评测和人工发布门禁。
- L2/L3 写操作不能绕过 RBAC、Approval 和 Executor。
- 执行不确定结果可以通过 Reconciliation 收敛。
- Verification 使用业务 SLO，不把 HTTP 200 当恢复。
- Trace 能回放 Skill、模型、工具、Checkpoint、重试、审批、执行和验证。
- 测试、故障实验、压测和评测数字都有可重复的原始证据。

最终项目描述：

> RelayOps 是一个面向研发团队的 AI Incident Response 与安全修复平台。它以 Go 控制面保证事务、实时协作、任务租约、权限和副作用，以可恢复的 Python Agent Runtime 编排版本化 Skill 和受策略约束的 Tool/MCP，使用 Golden Dataset、Replay、Trace 和人工门禁持续评测，并通过审批、持久幂等 Executor、对账与 SLO Verification 完成安全、可审计的故障处理闭环。
