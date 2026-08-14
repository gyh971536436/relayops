# RelayOps 告警风暴与高并发 Incident Agent 升级路线

> 文档用途：下一轮 Vibe Coding 的主实施手册。每个阶段必须独立设计、实现、测试、验收和提交，禁止一次提示词跨阶段改造整个仓库。
>
> 最终定位：将 RelayOps 从“收到一条告警后启动一次 AI 调查”的演示系统，升级为“面向告警风暴的事件关联、证据驱动调查与安全处置平台”。

## 0. 为什么要进行这轮升级

RelayOps 已经具备 Go Core、PostgreSQL、Redpanda/Kafka Consumer、Outbox/Inbox、WebSocket、Durable Agent Task、Evidence Ledger、Context Compression、Tool Governance、Skill、MCP、Replay Evaluation、审批执行和健康监测。下一步不应继续横向堆框架，而应补齐真实业务链路和可证明的系统能力。

当前最值得解决的问题是：

1. 当前主要通过 `source + fingerprint` 将单条告警关联 Incident，缺少 `AlertEvent → AlertGroup → Incident` 的聚合层。
2. 单次微服务故障可能产生大量实例级、上下游和重复告警；如果每条告警都创建 Incident 或启动 Agent，会形成任务放大。
3. 当前多 Agent 能并行调查，但缺少全局、租户、Incident、Tool 和模型维度的统一准入与公平调度。
4. 当前 Agent 主流程是自研 `asyncio + GraphState` 阶段编排，适合固定 DAG；缺少“提出假设—发现证据缺口—继续调查—人工中断”的动态循环。
5. 已有 WebSocket 单机 Hub、断线补拉和有界队列，但多实例广播、慢消费者和热点房间仍需形成完整方案。
6. 已有评测与指标基础，但还没有用告警风暴、热点租户、Consumer Lag 和下游故障证明系统容量。

本轮升级的核心不是“让 Agent 无限并发”，而是：

```text
海量 AlertEvent
  → 归一化、幂等、分组、抑制和关联
  → 少量可操作的 Incident
  → 有准入、有预算、有证据的并行 Agent 调查
  → 人工审批和幂等执行
  → 恢复验证、回放评测和容量证据
```

## 1. 参考方案与设计取舍

### 1.1 借鉴什么

| 方案 | 借鉴点 | RelayOps 落点 |
|---|---|---|
| Prometheus Alertmanager | 分组路由、`group_wait`、`group_interval`、`repeat_interval`、Inhibition | 告警组生命周期、风暴压缩和症状抑制 |
| Grafana Alerting / OnCall | Grouping ID、团队路由、升级策略 | 稳定 `group_key`、责任团队和房间参与者 |
| Keep | 声明式 Trigger-Step-Action | 版本化归一化、富化与路由规则 |
| OneUptime | Incident 声明、分配、沟通、恢复和复盘闭环 | Incident 状态机和时间线 |
| Kafka / Redpanda | 分区内有序、Consumer Group、回放 | 突发流量削峰、横向消费和异步投影 |
| Temporal | Durable Execution、Lease、失败恢复语义 | 借鉴语义；当前不引入第二套工作流事实源 |
| LangGraph | StateGraph、Subgraph、Checkpointer、Interrupt | 仅用于一次 AgentRun 内的动态调查 |
| KEDA | 根据 Consumer Lag 扩缩容 | Kubernetes 阶段的 Worker 弹性伸缩 |

参考资料：

- [Alertmanager 配置与分组/抑制](https://github.com/prometheus/alertmanager/blob/main/docs/configuration.md)
- [Grafana Alert Grouping](https://grafana.com/docs/grafana/latest/alerting/fundamentals/notifications/group-alert-notifications/)
- [Grafana OnCall](https://grafana.com/oss/oncall/)
- [Keep](https://github.com/keephq/keep)
- [OneUptime](https://github.com/OneUptime/oneuptime)
- [Kafka Consumer 与 Partition](https://kafka.apache.org/0110/documentation.html)
- [Temporal Durable Execution](https://docs.temporal.io/)
- [LangGraph Interrupt](https://langchain-ai.github.io/langgraph/concepts/breakpoints/)
- [LangGraph Subgraph](https://docs.langchain.com/oss/python/langgraph/use-subgraphs)
- [KEDA Kafka Scaler](https://keda.sh/docs/2.20/scalers/apache-kafka/)

### 1.2 明确不照搬什么

- 不复制完整监控平台：RelayOps 不存储全部 Metrics、Logs 和 Traces，只通过 Tool/MCP 查询外部数据源。
- 不复制 PagerDuty 的全部排班和计费能力：演示阶段使用种子用户、团队和简化升级策略。
- 不让 LLM 直接决定 Incident 合并：第一版关联必须是确定性、可解释和可回放的；LLM 只提供候选建议。
- 不同时维护 Core Scheduler、Temporal Workflow、LangGraph 三套任务事实：Core 负责业务任务，LangGraph 只负责 AgentRun 内部节点状态。
- 不为了“分布式”按名词拆微服务：先形成模块边界，只有存在独立扩缩容或故障隔离证据后才拆进程。

## 2. 统一领域模型

### 2.1 四个核心对象

```text
AlertEvent   原始告警事实；不可变，可重复投递，可回放
AlertGroup   同一时间窗口内、属于同一故障现象的一组告警
Incident     需要团队独立响应、调查和处置的业务故障
Room         围绕一个 Incident 的实时协作空间
```

核心不变量：

- 一条 `AlertEvent` 最多属于一个 `AlertGroup`。
- 一个 `AlertGroup` 在同一时刻最多指向一个主要 `Incident`。
- 多个 `AlertGroup` 可以关联一个 `Incident`。
- 一个 Incident 对应一个主要 Room，但可以拥有多次 AgentRun。
- RESOLVED 告警只表示信号恢复，不直接关闭 Incident。
- 所有关联和抑制决策必须记录策略版本和原因。

### 2.2 建议状态机

```text
AlertGroup:
OPEN → FIRING → ACKNOWLEDGED → RESOLVED
                 └→ SILENCED

Incident:
DETECTED → TRIAGING → INVESTIGATING → WAITING_APPROVAL
  → MITIGATING → VERIFYING → RECOVERED → CLOSED
任意处理中状态可进入 UNKNOWN 或 CANCELLED

AgentRun:
QUEUED → RUNNING → WAITING_HUMAN → SUCCEEDED
                    ├→ PARTIAL
                    ├→ FAILED
                    ├→ TIMED_OUT
                    └→ CANCELLED
```

### 2.3 建议数据表

新表采用 additive migration，不破坏现有 `alerts` 和公开 API：

```text
tenants
service_catalog
service_dependencies
alert_events
alert_groups
alert_group_members
correlation_decisions
incident_relations
incident_participants
routing_rules
escalation_policies
concurrency_policies
concurrency_leases（只有数据库租约方案需要）
```

关键唯一约束：

```text
alert_events(source, source_event_id)
alert_group_members(alert_event_id)
alert_groups(tenant_id, group_key, generation)
correlation_decisions(alert_group_id, strategy_version, decision_hash)
incident_participants(incident_id, subject_type, subject_id, role)
```

## 3. 目标架构与边界

```text
Alert Sources
  → Alert Gateway（鉴权、校验、限流、归一 Envelope、快速 202）
  → alerts.raw.v1
  → Normalizer（源格式转换、脱敏、幂等）
  → alerts.normalized.v1
  → Correlation Worker（分组、时间窗口、拓扑抑制、关联）
  → AlertGroup / Incident Control Plane（PostgreSQL 事实源）
  → Agent Scheduler（优先级、公平性、预算、背压）
  → Agent Runtime（动态调查图 + Evidence Ledger + Harness）
  → Approval / Executor / Verification
  → Room Timeline / WebSocket / Replay / Evaluation
```

### 3.1 数据平面与控制平面

| 平面 | 负责 | 不负责 |
|---|---|---|
| Redpanda 事件平面 | 削峰、广播、分区消费、回放、Lag | Incident 最终状态、权限和审批事务 |
| Go Core 控制平面 | 状态机、RBAC、任务、审批、执行、事务 | LLM 推理和大规模原始日志存储 |
| Python Agent 平面 | 调查计划、证据收集、诊断和建议 | 直接修改 Incident 真相、绕过审批写生产 |
| PostgreSQL | 业务事实、幂等、Outbox/Inbox、租约 | 高频临时 Presence 和大规模事件广播 |
| Redis（可选） | 限流、Presence、短缓存、Singleflight | Incident 和执行状态的唯一事实源 |

### 3.2 Topic 规划

```text
alerts.raw.v1                 原始标准 Envelope
alerts.normalized.v1          归一化告警
alert-groups.changed.v1       告警组变更
incidents.commands.v1         Incident 异步命令
agent-tasks.ready.v1          Durable Task 唤醒事件
trace.events.v1               非关键 Trace 事件
alerts.retry.v1               有界重试
alerts.dlq.v1                 不可恢复消息
```

分区策略：

- Raw Topic 使用 `tenant_id + source`，避免单个 group key 直接形成接入热点。
- Normalized Topic 重新按 `tenant_id + group_key` 分区，保证同组事件在一个消费者内有序。
- Trace Topic 按 `tenant_id + incident_id` 分区，保持单 Incident 时间线顺序。
- 分区数决定同 Consumer Group 的有效最大并行度；扩容前必须先观察分区热点和 Lag。

## 4. 全阶段实施路线

| 阶段 | 主题 | 最主要成果 | 是否改变线上语义 |
|---|---|---|---|
| 0 | 契约、ADR 与容量基线 | 领域模型、SLO、风暴 Dataset、Baseline | 否 |
| 1 | 流式告警接入与归一化 | Raw/Normalized Topic、Schema、Retry/DLQ | 是，兼容旧入口 |
| 2 | Alert Group 与确定性关联 | 分组窗口、抑制、Incident 关联 | 是 |
| 3 | 并发准入与公平调度 | 多级配额、优先级、公平队列、降级 | 是 |
| 4 | 动态 Agent 调查图 | LangGraph 子图、循环、Interrupt、恢复 | 是，先 Shadow |
| 5 | 团队路由与实时协作扩展 | Owner、参与者、升级策略、多实例 WS | 是 |
| 6 | 性能、混沌与弹性伸缩 | 压测报告、容量模型、故障恢复、KEDA 可选 | 否 |
| 7 | 回放优化与产品收口 | 关联评测、Agent 质量门禁、前端演示闭环 | 是 |

---

## 阶段 0：领域契约、ADR 与容量基线

> 实施状态：已完成。产物位于 `docs/adr/004～006`、`packages/contracts` 和 `benchmarks/storm`；默认报告通过 `make storm-baseline` 生成。

### 目标

先冻结业务语义和真实性能基线，避免后续把“减少 Agent 数量”误写成“系统吞吐提升”。

### 详细路线

1. 新增 ADR：告警、告警组、Incident、Room 的边界。
2. 新增 ADR：Redpanda 事件平面与 PostgreSQL 事实源边界。
3. 新增 ADR：Core Durable Task 与 LangGraph Checkpoint 的职责边界。
4. 定义统一 `AlertEnvelopeV1`，包含租户、源事件 ID、服务、环境、区域、类型、严重级别、开始/结束时间、标签和 Schema Version。
5. 编写 Storm Fixture Generator，生成：
   - 完全重复告警；
   - 多实例同类告警；
   - 上下游连锁告警；
   - 乱序 FIRING/RESOLVED；
   - 延迟到达；
   - 热点租户与普通租户混合流量。
6. 运行现有入口、Consumer、Agent、WebSocket 基线并保存报告。
7. 建立目标而不是宣传数据：目标数据在阶段 6 压测通过前不得写入简历成果。

### 推荐产物

```text
docs/adr/004-alert-group-incident-boundary.md
docs/adr/005-event-plane-control-plane.md
docs/adr/006-agent-checkpoint-authority.md
packages/contracts/alert-envelope-v1.*
benchmarks/storm/generator.*
benchmarks/reports/storm-baseline.json
```

### 验收

- 相同种子能生成完全一致的测试事件。
- Dataset 明确标注哪些事件应被去重、分组、抑制和关联。
- 报告包含吞吐、P50/P95/P99、错误率、Consumer Lag、重复 Incident 数、AgentRun 数和数据库连接池指标。
- 文档明确当前 Agent 使用自研 GraphState，不能误称已经使用 LangGraph。

### Git 提交建议

```text
docs(architecture): define alert storm domain and capacity baseline
```

### Vibe Coding 提示词

```text
你现在负责 RelayOps 告警风暴升级的阶段 0，只做契约、ADR、测试数据和基线，不实现告警分组业务。

开始前完整阅读 README.md、docs/RELAYOPS-UPGRADE-PLAN.md、docs/AGENT-HARNESS-OPTIMIZATION.md、现有 alert migration、event consumer、agent task 和 benchmark。先用代码证据描述当前事实，不得假设 LangGraph、Redis Cluster 或 Kubernetes 已经存在。

请完成：
1. 新增 ADR，定义 AlertEvent、AlertGroup、Incident、Room 的关系与不变量；
2. 新增事件平面/控制平面 ADR，明确 Redpanda 不是业务事实源；
3. 新增 Agent Checkpoint 边界 ADR，明确 Core Durable Task 和未来 LangGraph Checkpointer 的职责；
4. 定义兼容现有 webhook 的 AlertEnvelopeV1；
5. 新增确定性的告警风暴 Fixture Generator，覆盖重复、多实例、上下游、乱序、延迟和热点租户；
6. 新增可重复运行的 Baseline 命令，保存吞吐、延迟、错误、Lag、Incident 数和 AgentRun 数；
7. 更新文档命令并运行相关测试。

约束：不新增数据库表，不改变线上 API，不引入 LangGraph/KEDA，不写未经压测的性能结论。完成后列出产物、命令、报告路径、风险，并停止在阶段 0。
```

---

## 阶段 1：流式告警接入与归一化

> 实施状态：已完成。实现说明与验收见 `docs/ALERT-STORM-PHASE1.md`。

### 目标

让 Webhook 入口只完成可靠接入，不在请求链路同步创建 Agent 调查；通过 Redpanda 削峰并形成可重放的归一化流。

### 详细路线

1. 保留现有 `/internal/v1/alerts` 兼容模式，增加异步接入 Feature Flag。
2. 接入层完成 Token、Tenant、Payload 大小、Schema、时间戳和枚举校验。
3. 生成稳定 `event_id` 和 `idempotency_key`，原始 Payload 脱敏后持久化或进入 Raw Topic。
4. 使用现有 Outbox 保证数据库接收记录和发布事件一致；HTTP 成功后返回 `202`。
5. Normalizer Consumer 将 Alertmanager/Grafana/Demo 格式转换为统一模型。
6. 使用 Inbox 防止重复处理，提交 Offset 前完成业务事务。
7. 实现指数退避、最大尝试次数、Retry Topic 和 DLQ；错误分为可重试、数据非法和永久失败。
8. 暴露 Producer 错误、Consumer Lag、处理速率、重试数、DLQ 数和处理延迟。
9. 不在这一阶段做复杂分组；Normalized Event 可以暂时走旧 Incident 逻辑。

### 数据与接口要点

```text
AlertEnvelopeV1
  event_id
  idempotency_key
  tenant_id
  source / source_event_id
  service / environment / region
  alert_class / severity / status
  starts_at / ends_at / received_at
  labels / annotations
  schema_version
  trace_id
```

必须测试：重复投递、Consumer 崩溃、Offset 未提交重放、非法 Schema、消息过大、旧版本兼容。

### 验收

- 同一 `source_event_id` 重复发送只生成一条逻辑 AlertEvent。
- API 不等待 Agent，突发流量由 Topic 吸收。
- Consumer 在事务提交前崩溃，重启后可安全重放。
- 永久非法消息进入 DLQ，不阻塞同分区后续消息。
- 旧 Webhook 测试仍然通过。

### Git 提交建议

```text
feat(alerts): add replayable normalized alert ingestion pipeline
```

### Vibe Coding 提示词

```text
实现 docs/ALERT-STORM-INCIDENT-PLATFORM-UPGRADE.md 的阶段 1，且只实现阶段 1。

先阅读 services/core 中现有 alerts、outbox、messaging、eventconsumer、inbox、retry/DLQ、配置和迁移。复用既有模式，不创建第二套消息基础设施。

请完成：
1. 设计 additive migration 和 AlertEnvelopeV1，保持现有 alert webhook 兼容；
2. 增加异步接入 Feature Flag，Webhook 完成校验、幂等接收和 Outbox 后快速返回；
3. 增加 raw/normalized topic 配置和 Normalizer Consumer；
4. 使用 Inbox + 数据库事务实现 at-least-once 下的业务幂等；
5. 实现错误分级、指数退避、Retry 和 DLQ；
6. 增加低基数 Prometheus 指标和健康检查；
7. 编写重复投递、崩溃重放、非法消息、DLQ 和兼容性测试；
8. 更新环境变量、Compose 和验收文档。

约束：不要在 HTTP Handler 中启动 Agent；不要承诺 exactly-once；不要实现阶段 2 分组；不要把 Kafka 当 Incident 事实源。完成后运行 Go 全量测试和相关集成测试，输出 migration、topic、幂等边界和验收结果，然后停止。
```

---

## 阶段 2：Alert Group、抑制与确定性 Incident 关联

> 实施状态：已完成。实现说明与验收见 `docs/ALERT-STORM-PHASE2.md`。

### 目标

将大量原始告警压缩为少量可操作的 AlertGroup，并通过可解释规则创建或关联 Incident，阻止“一条告警启动一次 Agent”的任务放大。

### 详细路线

1. 新增 `alert_groups`、`alert_group_members`、`correlation_decisions`。
2. 定义版本化 `group_key`：

```text
hash(tenant_id, environment, service, alert_class, selected_labels)
```

3. 实现 `group_wait`：首次告警先形成待确认组，等待同类事件聚集。
4. 实现 `group_interval`：控制同组更新和 Agent 再调查频率。
5. 实现 `repeat_interval`：长期未恢复时产生提醒，不重复创建 Incident。
6. 引入 `service_catalog` 和 `service_dependencies`，支持根因候选和上下游症状抑制。
7. 关联规则顺序：精确重复 → 同组窗口 → 已有 Incident → 拓扑关联候选 → 新建 Incident。
8. 所有规则输出 `CorrelationDecision`：策略版本、输入特征、结果、原因和置信度。
9. 使用事务和行锁/乐观锁避免两个 Worker 同时创建相同 Group 或 Incident。
10. LLM 只可创建建议，不可直接 Merge；人工 Merge/Unmerge 必须产生审计事件。

### 并发一致性策略

- 使用唯一约束兜底重复 Group。
- 使用短事务更新 Group 计数和时间窗口。
- 避免在事务内调用 LLM、HTTP Tool 或消息发送。
- 对乱序 RESOLVED 使用事件时间和状态版本，不能覆盖更新的 FIRING 状态。
- Correlation 失败可重放，但同一 Decision Hash 不能重复写入。

### 验收

- 10,000 条风暴 Fixture 被聚合为预期数量的 AlertGroup/Incident。
- 同组并发消息不会创建重复 Incident。
- 上游根因 FIRING 时，下游症状可被标记为 inhibited，但原始 AlertEvent 不被删除。
- 迟到和乱序事件不会错误关闭 Group。
- 每次关联都能在 API/时间线解释“为什么”。

### Git 提交建议

```text
feat(correlation): add deterministic alert grouping and inhibition
```

### Vibe Coding 提示词

```text
实现告警风暴升级阶段 2：Alert Group、确定性关联和抑制。不要进入 Agent 调度阶段。

先阅读阶段 0 ADR、阶段 1 AlertEnvelope、现有 Incident 创建事务、Room/Outbox、乐观锁和数据库测试。先输出设计摘要，再改代码。

请完成：
1. additive migration：alert_groups、alert_group_members、correlation_decisions、service_catalog、service_dependencies；
2. 实现版本化 group_key 和配置化 selected_labels；
3. 实现 group_wait、group_interval、repeat_interval 的确定性时间语义；
4. 实现精确去重、同组关联、已有 Incident 关联和基于服务拓扑的 inhibition；
5. 在一个短数据库事务中完成 Group/Incident/RoomEvent/Outbox 更新；
6. 使用唯一约束和并发测试证明不会重复建组、建 Incident；
7. 保存 correlation strategy version、reason、features 和 decision hash；
8. 增加查询 API，让前端可以显示组内告警、抑制关系和关联原因；
9. 使用阶段 0 固定 Dataset 编写聚合、乱序、迟到、并发和恢复测试。

约束：第一版不得让 LLM 自动合并 Incident；不得删除被抑制的原始告警；不得在事务中调用外部服务；不得改成一条告警一个房间。运行全量测试，报告压缩结果只写实测值，然后停止。
```

---

## 阶段 3：并发准入、公平调度与过载降级

> 实施状态：已完成。实现、配置与验收见 `docs/ALERT-STORM-PHASE3.md`。

### 目标

控制“Incident → AgentRun → Specialist → Tool/LLM”的放大链路，保证热点租户、热点 Incident 或慢下游不会拖垮系统。

### 详细路线

1. 在创建 AgentRun 前增加 Admission Control，而不是任务创建后才限流。
2. 定义分层并发策略：全局、租户、严重级别、Incident、Skill、Tool、Provider。
3. 调度采用 `Severity Priority + Tenant Weighted Fair Queue`，SEV1 优先，但不能无限饿死其他租户。
4. 使用 PostgreSQL Durable Task 保存任务事实；Redpanda 只发 ready/wakeup 事件。
5. Worker Claim 使用 Lease、过期回收和 fencing token，避免旧 Worker 完成已转移任务。
6. Agent 内部所有并行调用使用 Semaphore/TaskGroup 和统一取消传播，禁止无界 `gather`。
7. Tool Gateway 增加 Bulkhead、Timeout、Retry Budget、Circuit Breaker、Cache 和 Singleflight。
8. 明确重试矩阵：只对幂等读操作和明确可重试错误重试，写操作交给 Executor 对账。
9. 过载时按等级降级：
   - 暂缓 SEV3；
   - 同 Group 共享查询；
   - 跳过可选 Skill；
   - 使用规则分诊替代 LLM；
   - 保留 Incident/Approval/Execution 核心状态。
10. 暴露 Queue Wait、Admission Reject、Active Lease、Provider Saturation、Circuit State 和公平性指标。

### 推荐初始配置

以下只是默认配置，不是性能结论：

```text
global_active_runs=100
tenant_active_runs=20
incident_specialists=4
metrics_tool_concurrency=50
logs_tool_concurrency=30
model_provider_concurrency=40
executor_concurrency=5
max_investigation_rounds=3
```

### 验收

- 单热点租户不能占满全局所有 Slot。
- SEV1 能优先，但持续 SEV1 下普通任务仍获得可配置的最小份额。
- Provider 超时触发熔断后，不继续堆积调用。
- Worker Lease 过期后任务能恢复，旧 Worker 结果被 fencing token 拒绝。
- 所有队列有界，所有并发有可观察上限。

### Git 提交建议

```text
feat(scheduler): add fair admission control and overload protection
```

### Vibe Coding 提示词

```text
实现告警风暴升级阶段 3：Agent 并发准入、公平调度和过载降级。

先阅读 Core 的 agent_tasks/lease/checkpoint、Agent worker/stage_runner/harness/governance/budget、Tool 调用审计、健康监测和现有并发测试。保持 PostgreSQL Task 为事实源。

请完成：
1. 设计配置化的 global/tenant/incident/skill/tool/provider 并发预算；
2. 在 AgentRun 创建前实现 Admission Control；
3. 实现严重级别优先和租户加权公平，增加防饥饿 aging；
4. 扩展 Lease 使用 fencing token，补充过期恢复与旧 Worker 冲突测试；
5. 将 Agent 内无界并发改为 Semaphore 或 TaskGroup，并传播 deadline/cancellation；
6. 为 Tool 增加 bulkhead、超时、有限重试、熔断、短缓存和 singleflight；
7. 实现 NORMAL/DEGRADED/CRITICAL 过载状态及确定性降级规则；
8. 增加低基数指标和可重复的热点租户压力测试；
9. 更新配置、运行手册和验收说明。

约束：Redpanda 只能唤醒任务；不要引入 Temporal；不要用进程内计数作为分布式唯一真相；不要对写操作自动重试；不要写无界 asyncio.gather。完成后报告公平性、上限和恢复测试，并停止。
```

---

## 阶段 4：LangGraph 动态调查与人机协同

> 实施状态：已完成 Shadow 版本。旧图仍为正式路径；动态图、持久 Checkpointer、对比评测和 Approval Interrupt 已实现，详见 `docs/ALERT-STORM-PHASE4.md`。

### 目标

在保留 Core Durable Task、Evidence Ledger 和 Agent Harness 的前提下，将一次 AgentRun 内部的固定调查流程升级为可恢复、可解释、有界循环的动态调查图。

### 设计边界

```text
Core/PostgreSQL：AgentRun、Task、Lease、审批、执行、业务时间线
LangGraph：一次 investigation 内的节点状态、分支、循环和 Interrupt
Evidence Ledger：不可变证据和引用关系
Context Snapshot：模型视图，可压缩、可重建
```

Core Checkpoint 只保存粗粒度 Stage 和 LangGraph Thread/Checkpoint 引用；LangGraph 不直接更新 Incident 表。

### 动态图

```text
TRIAGE
  → GENERATE_HYPOTHESES
  → PLAN_EVIDENCE
  → PARALLEL_SPECIALIST_SUBGRAPHS
  → GAP_ANALYSIS
      ├─ 信息不足且预算允许 → REPLAN → 再调查
      ├─ 存在矛盾 → RESOLVE_CONFLICT / ABSTAIN
      └─ 信息充分 → DIAGNOSE
  → PROPOSE_ACTION
      ├─ 只读建议 → COMPLETE
      └─ 写操作 → INTERRUPT_FOR_APPROVAL
  → Core Executor → VERIFY
```

### 详细路线

1. 新增 LangGraph 依赖并固定版本，先写 ADR 和最小 Spike。
2. 定义 Typed State，只保存 ID、结构化小对象和 Checkpoint 引用，不塞完整日志。
3. 将 Metrics/Logs/Deploy/Runbook 包装成 Specialist Subgraph，继续通过 Harness 调用 Tool。
4. 并行分支必须共享统一 Deadline、Budget 和 Cancellation Scope。
5. Gap Analysis 必须是结构化输出；循环受 `max_rounds/tool_calls/token/deadline` 共同限制。
6. Evidence Conflict 未解决时降低置信度或 Abstain，不允许为了输出答案覆盖冲突。
7. 写操作使用 Interrupt 等待 Core Approval；恢复必须使用稳定 `thread_id=agent_run_id`。
8. 先 Shadow：旧 Graph 产生正式结果，新 LangGraph 只记录对比；通过质量门禁后切换。
9. 保留旧 Graph Feature Flag 和快速回退路径。

### 验收

- 固定 Dataset 上新旧结果可对比。
- Worker 在任意节点退出后可从正确 Checkpoint 恢复。
- 已完成的只读节点不会因并行分支失败而无限重复。
- 调查循环绝不超过预算。
- Interrupt 后重启进程仍可从审批位置继续。
- Diagnosis 的每个关键结论都能引用 Ledger Evidence ID。

### Git 提交建议

```text
feat(agent): add bounded durable investigation graph
```

### Vibe Coding 提示词

```text
实现告警风暴升级阶段 4：使用 LangGraph 增加动态调查图。必须保持 Core Durable Task 为业务事实源，并先以 Shadow 模式接入。

开始前阅读 docs/AGENT-HARNESS-OPTIMIZATION.md、Agent graph/stage_runner/worker/harness/evidence/context/compression/governance/evals，以及 Core task/checkpoint/approval API。先新增 ADR 说明双层 Checkpoint 边界。

请完成：
1. 固定兼容的 LangGraph 版本，定义 typed investigation state；
2. 实现 triage、hypothesis、plan、specialist subgraphs、gap analysis、bounded replan、conflict resolution、diagnosis 和 approval interrupt；
3. 所有 Tool 调用必须继续经过现有 Harness、Policy、预算和审计；
4. 使用 agent_run_id 作为稳定 thread_id，配置持久 Checkpointer；
5. Core 只保存粗粒度状态和 graph checkpoint reference；
6. 设置 rounds、tool calls、tokens、deadline 四重停止条件；
7. 实现旧 Graph/new Graph Shadow 对比和 Feature Flag 回退；
8. 编写节点崩溃恢复、并行部分成功、预算停止、冲突 abstain、interrupt 恢复和引用完整性测试；
9. 运行 validation 和 holdout，生成报告但不得为了通过测试读取或调参 holdout 标准答案。

约束：不要让 LangGraph 写 Incident 业务表；不要绕开 Evidence Ledger；不要在 State 中保存整段原始日志；不要移除旧 Graph；不要进入阶段 5。完成后报告状态所有权、恢复语义、评测差异和回退方法。
```

---

## 阶段 5：团队路由、房间参与者与多实例实时协作

### 目标

补齐“故障发生后谁进入房间、谁负责响应、多个 Core 实例如何广播”的产品闭环，但不建设完整企业 IAM。

### 详细路线

1. 增加种子 `team`、`service owner`、`incident commander`、`responder` 和 `observer`。
2. Routing Rule 根据 Tenant、Service、Environment、Severity 选择 Owner Team。
3. Escalation Policy 支持：立即通知负责人、超时升级 Team Lead、SEV1 增加平台团队。
4. 创建 Incident 时自动添加系统 Agent、Owner Team 值班人和创建者。
5. 人工邀请、移除和角色变更必须经过 RBAC 并写时间线。
6. Presence 保持临时状态；RoomEvent 和 `room_seq` 继续作为断线恢复事实。
7. 多 Core 实例使用事件总线广播 RoomEvent；Hub 只发送新事件，不承担历史补拉。
8. 每连接保持有界队列；慢客户端达到阈值后断开，并携带最后确认 Cursor 重连补拉。
9. 避免按房间在数据库长轮询；使用事件通知唤醒，再通过数据库序号校验。
10. 前端增加 AlertGroup、关联原因、参与者角色、Agent 调查状态、审批和恢复验证视图。

### 为什么补拉不走 Hub 队列

Hub 队列用于低延迟推送“新消息”，容量有限；历史补拉可能包含大量事件，如果进入 Hub 会挤占实时消息并放大慢消费者问题。补拉应通过带分页的 HTTP API 按 `room_seq > cursor` 查询，完成后再加入实时流。

### 验收

- Incident 自动分配到正确团队和演示值班人。
- 无权限用户不能审批、执行或修改参与者角色。
- 两个 Core 实例上的客户端能收到同一 RoomEvent。
- 断线期间产生的消息可按序补齐，且不会重复渲染。
- 慢消费者不会阻塞房间 Hub 或其他客户端。

### Git 提交建议

```text
feat(collaboration): add ownership routing and clustered realtime delivery
```

### Vibe Coding 提示词

```text
实现告警风暴升级阶段 5：团队路由、Incident 参与者和多实例 WebSocket。不要实现完整注册、SSO 或企业通讯录。

先阅读 Auth/RBAC、Incident/Room、WebSocket Hub、room_seq 补拉、Outbox/Consumer 和现有健康检查。保持数据库事件为事实源，Hub 只做有界实时推送。

请完成：
1. additive migration：teams、service ownership、incident participants、routing rules、escalation policies；
2. 使用种子数据提供演示团队和用户；
3. Incident 创建时根据 service/severity 自动选择团队和参与者；
4. 实现 participant 角色 RBAC 与审计事件；
5. 使用现有事件流或合适的广播适配器支持多 Core 实例 WebSocket；
6. 保留每连接有界队列、慢客户端断开、心跳和 cursor 补拉；
7. 补拉必须走分页 HTTP room_seq API，不能把历史消息塞入 Hub 队列；
8. 前端显示告警组、关联理由、参与者、Agent 状态、审批和验证；
9. 增加双实例、断线重连、重复事件、慢消费者和权限测试。

约束：Presence 不能成为成员事实；不能因为广播失败回滚已提交业务事务；不要构建完整 IAM；不要让前端自行判断权限。完成后给出双实例验收命令和失败恢复说明，然后停止。
```

---

## 阶段 6：性能、混沌、容量模型与弹性伸缩

### 目标

用可复现数据证明系统在告警风暴下如何退化、恢复和扩容，形成简历数字和面试证据。

### 压测分层

1. 接入层：只测 Webhook、Outbox 和 Raw Topic。
2. Consumer 层：测 Normalize、Correlation、Projection 和 Lag 恢复。
3. Scheduler 层：使用 Mock LLM/Tool，测公平性、队列和预算。
4. Agent 层：小规模真实模型，测质量、Token、延迟和费用。
5. Realtime 层：测连接、广播、慢消费者和断线补拉。
6. E2E：从告警风暴到 Incident、Agent、审批、执行和验证。

### 必做场景

```text
steady-load              持续稳定告警
storm-burst              60 秒突发风暴
hot-tenant               单租户占大部分流量
hot-group-key            单服务/单告警组热点
consumer-crash           Offset/Inbox 恢复
db-pool-exhaustion       连接池接近上限
provider-timeout         LLM/Logs/Metrics 超时
redpanda-unavailable     发布失败和 Outbox 积压
slow-websocket-client    Hub 有界队列
agent-worker-restart     Lease/Checkpoint 恢复
executor-unknown         写操作结果不确定与对账
```

### 指标与目标

目标必须由本机/CI 环境修订并记录硬件条件：

```text
ingestion events/s
P50/P95/P99 latency
error/retry/DLQ rate
consumer lag and recovery time
alert-to-group compression ratio
duplicate incident ratio
agent queue wait and active runs
tenant fairness index
tool/model saturation
DB pool wait/acquire timeout
WebSocket delivered/replayed/dropped
token/cost per incident
```

初始挑战目标，不得在通过前写成成果：持续 1,000 events/s、5,000 events/s 突发 60 秒、100 活跃 Incident、1,000 WebSocket 连接、核心状态零丢失、非法 Tool 执行为零。

### KEDA 可选项

只有已有 Kubernetes 环境时才增加：

- 根据 Consumer Lag 扩缩 Normalizer/Correlation Worker。
- `maxReplicaCount` 不超过有效分区数，除非明确允许空闲 Consumer。
- 结合 Lag、处理速率和数据库饱和度，避免只看 CPU。
- 配置扩容冷却、防抖和最小副本，避免频繁 Rebalance。

没有 Kubernetes 时，使用多进程/多容器手动扩容同样可以完成核心验收。

### 验收

- 每个场景有脚本、配置、原始结果和 Markdown 报告。
- 报告记录 Commit、时间、机器规格、依赖版本和数据种子。
- 失败情况下证明无核心状态丢失，并说明允许的降级。
- 能找出系统第一瓶颈，而不是只展示一张漂亮曲线。
- 简历数字只引用通过且可复现的报告。

### Git 提交建议

```text
test(performance): add alert storm capacity and chaos evidence
```

### Vibe Coding 提示词

```text
实现告警风暴升级阶段 6：性能、混沌和容量证据。本阶段原则上不改变业务语义，发现缺陷时先记录并做最小修复。

先阅读 benchmarks、健康监测、Prometheus 指标、Kafka Consumer、连接池、WebSocket、Agent Task/Lease、Executor 对账和阶段 0 Baseline。检查本机是否具备 Docker/Kubernetes；没有 Kubernetes 时不得阻塞，使用本地进程完成压测。

请完成：
1. 为接入、Consumer、Scheduler(Mock Tool/LLM)、真实 Agent 小流量、WebSocket 和 E2E 建立独立压测脚本；
2. 实现 steady、burst、hot tenant、hot key、consumer crash、DB pool、provider timeout、broker unavailable、slow client、worker restart 和 executor unknown 场景；
3. 自动收集吞吐、P95/P99、错误、Lag、恢复时间、压缩率、公平性、池等待、Token 和成本；
4. 报告记录 git commit、机器规格、依赖版本、种子和完整命令；
5. 生成 Markdown/JSON 报告，明确瓶颈、降级行为和优化建议；
6. 若存在 Kubernetes，再增加 KEDA Kafka Lag 配置；没有则写清手动扩容实验；
7. 更新简历证据索引，但只能引用实际结果。

约束：不要使用真实生产账户；负载测试默认 Mock LLM/Tool；不要伪造吞吐；不要只测平均延迟；不要因追求数字关闭幂等、审计或审批。完成后输出报告路径和可复现命令，然后停止。
```

---

## 阶段 7：回放评测、关联优化与产品收口

### 目标

将系统工程和 Agent 工程统一到同一套离线回放中，形成可演示、可解释、可比较的最终项目。

### 详细路线

1. 将固定告警流回放到新旧 Correlation Strategy，比较：
   - Duplicate Reduction；
   - Group Precision/Recall；
   - Incident Merge Precision；
   - Root/Symptom Inhibition Correctness；
   - Time-to-Incident。
2. 将同一 Incident Snapshot 输入旧 Graph 和 LangGraph，比较：
   - Diagnosis Correctness；
   - Evidence Coverage；
   - Citation Correctness；
   - Correct Abstention；
   - Tool Calls、Token、Cost、Latency。
3. Validation 用于开发，Holdout 只用于阶段门禁，防止测试集泄漏。
4. 增加 Strategy/Prompt/Skill/Tool/Model/Compression 版本元数据。
5. 设立双门禁：系统可靠性门禁和 Agent 质量门禁，任何一项失败都不能 Promotion。
6. 前端提供一个完整演示按钮：注入数据库连接池故障风暴 → 自动聚合 → 创建 Incident → 多 Agent 调查 → 审批 → 回滚 → 验证恢复。
7. 更新架构图、README、教程、面试文档和证据索引。

### 最终演示故事

```text
1. 点击“注入故障风暴”
2. 页面显示原始告警数量持续增加
3. 系统将其压缩为少量 AlertGroup 和一个 Incident
4. 房间自动加入 Order/DB 团队和 AI Agent
5. Agent 并行查询指标、日志、发布和 Runbook
6. 时间线展示证据、冲突、预算和调查轮次
7. Agent 给出带 Evidence ID 的根因和回滚提案
8. 有权限用户审批，Executor 幂等执行
9. Verification 确认 SLO 恢复，Incident 进入 RECOVERED
10. 页面展示新旧关联/Agent 版本对比和本次成本
```

### 验收

- 一条命令或一个按钮可完成完整演示。
- 关联结果和 Agent 结果都有版本、证据和可回放输入。
- 新版本不满足门禁时可以回退旧 Strategy/Graph。
- README 和面试文档只描述代码中真实存在的能力。
- 新环境可以按文档启动，不依赖人工修改数据库。

### Git 提交建议

```text
feat(replay): complete correlation and agent quality gates
docs(project): finalize alert storm incident response showcase
```

### Vibe Coding 提示词

```text
实现告警风暴升级阶段 7：统一回放评测和产品收口。先验证阶段 0～6 均已有独立提交和验收证据。

请完成：
1. 扩展现有 Evaluation Harness，使固定 Alert Stream 可同时回放旧/新 Correlation Strategy；
2. 增加 grouping precision/recall、incident merge precision、inhibition correctness、duplicate reduction 和 time-to-incident；
3. 使用同一 Incident Snapshot 对比旧 Graph 与 LangGraph 的诊断质量、引用、abstention、工具、Token、成本和延迟；
4. 保存 commit、dataset、strategy、prompt、skill、tool、model、compression 版本；
5. 实现 reliability gate + agent quality gate，并保留 Feature Flag 回退；
6. 完成前端一键故障风暴演示及全过程状态展示；
7. 更新 README、架构图、教程、面试讲稿、压测证据索引和验收脚本；
8. 运行全量测试、回放、验收和可执行压测，记录真实结果。

约束：Holdout 不得用于调参；不得伪造提升百分比；不得删除 Baseline；不得把候选策略直接设为生产默认；不得扩大到完整监控/IAM 平台。完成后输出最终演示步骤、门禁结果、回退方式、报告路径和仍存在的限制。
```

## 5. 全局工程规范

每一阶段都必须遵守：

1. 先阅读当前代码和测试，再写设计摘要，再修改代码。
2. 数据库只使用 additive migration，不修改已经应用的 migration。
3. 保持现有 API 兼容；新语义通过版本或 Feature Flag 灰度。
4. 所有消息消费按 at-least-once 设计，业务层必须幂等。
5. 所有队列、重试、并行、上下文和调用预算必须有界。
6. 所有写操作必须继续经过 RBAC、Approval、Executor、Idempotency 和 Verification。
7. 日志、Metric Label、Trace Attribute 不得携带高基数原始 Payload。
8. 测试至少覆盖正常、重复、并发、超时、取消、重启和降级。
9. 每一阶段单独提交；提交前运行受影响模块全量测试。
10. 不得把设计目标、Mock 测试结果或单机偶然数据写成生产能力。

## 6. 每阶段统一交付模板

Vibe Coding 完成一个阶段后，要求 AI 按以下格式交付：

```text
1. 本阶段完成内容
2. 关键设计决策与替代方案比较
3. 数据库/API/事件契约变化
4. 并发、一致性、失败恢复边界
5. 修改文件列表
6. 自动测试与实际结果
7. 手工验收命令和预期结果
8. 指标、Dashboard 和告警
9. Feature Flag 与回退步骤
10. 已知限制和下一阶段前置条件
11. 建议 Git commit message
```

## 7. 推荐学习顺序

开发过程中需要真正理解，而不是只让 AI 生成代码：

1. 阶段 0～2：重点掌握幂等、Outbox/Inbox、分区顺序、时间窗口、唯一约束和并发事务。
2. 阶段 3：重点掌握令牌桶、信号量、公平队列、Lease、Fencing Token、Bulkhead、熔断和背压。
3. 阶段 4：重点掌握 Agent State、Checkpoint、Interrupt、Context/Evidence 分离、预算和安全边界。
4. 阶段 5：重点掌握 WebSocket Hub、有界队列、心跳、Cursor Replay、多实例广播和 RBAC。
5. 阶段 6～7：重点掌握压测方法、Consumer Lag、容量模型、故障注入、离线评测和灰度回退。

面试前应能不看文档回答：

- 为什么一条 Alert 不能直接对应一个 Incident？
- 为什么分组优先使用确定性规则而不是 LLM？
- 为什么 Kafka/Redpanda 不是业务事实源？
- 为什么同一 Group 要按 Key 分区？热点 Key 怎么处理？
- 为什么消费者扩容受分区数限制？
- 为什么 PostgreSQL Task 是 Durable Truth，而 Kafka 只负责唤醒？
- 为什么补拉不走 WebSocket Hub 有界队列？
- 如何防止一个租户占满 Agent 和 Tool 资源？
- LangGraph 和 Core Checkpoint 分别保存什么？
- 为什么上下文摘要不能替代 Evidence Ledger？
- 为什么 LLM 不能直接执行回滚？
- 如何证明系统在告警风暴下没有丢状态？

## 8. 完成定义

这轮升级只有同时满足以下条件才算完成：

- 业务上：告警风暴能够被稳定压缩为少量 AlertGroup/Incident。
- 后端上：接入、消费、关联、调度、实时通信在重复、并发、重启和过载下行为明确。
- Agent 上：动态调查有证据、有预算、有 Checkpoint、有人工中断和回放门禁。
- 安全上：所有写操作仍经过确定性权限、审批、幂等执行和恢复验证。
- 工程上：每阶段有独立提交、自动测试、验收步骤、指标和回退路径。
- 证明上：所有简历数字来自可重复的报告，所有架构描述与仓库代码一致。
