# RelayOps 必背八股完整答案

## 使用方法

每题按“结论 → 原理 → 项目落点 → 故障窗口/取舍”的顺序练习：先掌握 P0 主问题，能够准确讲清项目当前实现和边界，再扩展高频追问。回答时以当前仓库可验证的代码、测试和文档为准，不把规划中的能力描述为已实现。

## 必须主动声明的项目边界

- 当前 Durable Worker 默认使用 LangGraph Primary；Legacy asyncio 图仅作为离线回归基线，动态图支持最多三轮有界补查和 Abstain。
- 当前默认使用 deterministic reasoner，固定 Fixture 的评测结果不代表线上模型效果。
- Runbook 已接入 PostgreSQL + pgvector Hybrid Retrieval、FTS 降级和权限前置过滤；默认离线 embedding 仍是确定性哈希向量，不能夸大为生产级语义模型效果。
- 当前评测 baseline 用于系统回归，不是线上模型效果。
- 当前是 Docker 演示环境，不能宣称已经过生产环境验证。
- 已实现 Kafka Consumer/Inbox/读模型闭环；真实多分区故障演练、DLQ 人工重放和 Consumer Lag 告警仍待补齐。
- 已实现 Core 间 Redis Pub/Sub 广播基础，但尚未拆成独立 Realtime Gateway，仍需通过 `room_seq` 补拉保证可靠恢复。

## 目录

- [第一章 项目开场与整体架构（1-4）](#第一章-项目开场与整体架构1-4)
- [第二章 PostgreSQL、事务与并发（5-11）](#第二章-postgresql事务与并发5-11)
- [第三章 Kafka 与分布式一致性（12-18）](#第三章-kafka-与分布式一致性12-18)
- [第四章 任务队列、租约与幂等（19-26）](#第四章-任务队列租约与幂等19-26)
- [第五章 WebSocket、Redis 与网络（27-32）](#第五章-websocketredis-与网络27-32)
- [第六章 Agent 编排与可靠性（33-40）](#第六章-agent-编排与可靠性33-40)
- [第七章 Agent 安全、MCP 与评测（41-48）](#第七章-agent-安全mcp-与评测41-48)
- [第八章 鉴权、可观测性、测试与生产化（49-60）](#第八章-鉴权可观测性测试与生产化49-60)

## 第一章 项目开场与整体架构（1-4）

### 1. 请用一分钟介绍 RelayOps

**标准回答：**

RelayOps 是一个 AI 原生的故障协同与安全执行平台。故障发生后，研发人员可以在 Incident 房间中实时协作，多个 Agent 并行查询指标、日志、发布记录和 Runbook，最后输出带证据引用的诊断结论。

系统不会让 Agent 直接执行高风险操作。Agent 只能生成结构化修复提案，经过人工审批后，由白名单 Executor 异步执行，再启动 Verification Task 检查 SLO 是否恢复。

这个项目重点解决四类问题：实时消息断线恢复、PostgreSQL 与 Kafka 双写一致性、重试导致的重复副作用，以及 Agent 的权限边界。核心原则是 PostgreSQL 保存业务事实，实时推送和 Kafka 都只是事实的传递或投影。

**项目落点：** 当前已实现 Go Core、PostgreSQL/Redis、Outbox Relay、Kafka/Redpanda、持久 Agent Task、异步执行任务、白名单 Executor 和恢复验证；只面向 Docker 演示环境。

**高频追问：** 你负责的核心部分是什么？可以按“问题—不变量—故障窗口—方案—验证—局限”的顺序回答。

**避免踩坑：** 不要只罗列 Go、Kafka、LangGraph，也不要声称系统已接入真实生产环境或达到生产级。

### 2. RelayOps 的整体架构是怎样的？

**标准回答：**

系统主要分为 Go Core、Python Agent Runtime 和 Executor 三个边界。Web 通过 HTTP 和 WebSocket 访问 Core；Core 负责认证、Incident、房间事件、审批、持久任务和实时推送。

PostgreSQL 是最终事实来源，保存 Incident、RoomEvent、Approval、AgentTask、ExecutionTask 和 Outbox。Redis 当前主要保存带 TTL 的 Presence；Kafka/Redpanda承载异步事件，但不替代 PostgreSQL 中的业务状态。

Agent Runtime 独立是因为模型生态、资源模型和发布节奏不同。Executor 独立是因为它持有产生副作用的能力，需要白名单、鉴权、幂等账本和审计，不能与模型推理混在同一个信任边界。

**项目落点：** Core 启动异步 Execution Worker；Outbox Relay 是独立进程；Agent Worker 通过 PostgreSQL 任务和租约工作；Executor 只注册固定演示回滚工具，不提供任意 Shell。

**高频追问：** 为什么 Executor 不能直接放在 Agent 服务里？因为“能提出操作”和“有权执行操作”必须是两个独立权限边界。

**避免踩坑：** 不要把 Kafka、Redis 描述为最终事实来源，也不要把组件独立部署等同于完整微服务治理。

### 3. 为什么 Core 采用模块化单体，而不是一开始拆成很多微服务？

**标准回答：**

Incident、Room、Message、Approval 和任务状态之间经常需要共享一个 PostgreSQL 本地事务。第一版放在同一个 Core 中，可以直接用数据库事务维护不变量，避免过早引入 RPC 失败和分布式事务。

拆分服务的依据应该是事务边界、资源模型、权限边界、变化速度和团队所有权，而不是服务数量。Agent Runtime 的语言和依赖明显不同，Executor 又是安全边界，所以这两部分值得独立。

模块化单体并不代表没有边界。Core 内仍应控制模块接口和依赖方向；只有当连接规模、独立 SLO、发布节奏或权限隔离提出明确要求时，再把 Realtime Gateway 等模块拆出去。

**项目落点：** 当前 WebSocket Hub、审批和业务 API 仍在同一 Core 进程；Agent Runtime、Executor 和 Outbox Relay 已经独立。

**高频追问：** 什么时候拆 Realtime Gateway？当长连接需要独立扩缩容、多 Core 实例需要跨实例广播，或者连接故障开始影响业务 API 时。

**避免踩坑：** 不要回答“微服务太复杂”就结束，要说明保留本地事务和降低故障组合数量的具体收益。

### 4. 一次故障处理请求如何穿过系统？核心不变量是什么？

**标准回答：**

用户创建 Incident 后，系统创建对应 Room。消息或状态变化会在一个数据库事务中更新业务状态、分配 `room_seq`、写入 RoomEvent，并同时写入 Outbox。事务提交后，本机 Hub 做低延迟 WebSocket 推送，Relay 稍后把 Outbox 发布到 Kafka。

诊断阶段由持久化 Agent Task 驱动。Agent Runtime 领取任务并并行收集证据，回调结果会持久化为 Agent 状态和 RoomEvent。高风险修复只能形成 ToolCall 与 Approval，不能由模型直接执行。

当前审批通过后不再同步调用 Executor，而是在同一事务中把 Approval 改为 `APPROVED`、ToolCall 改为 `QUEUED`、创建 ExecutionTask，并写入事件。Execution Worker 异步执行；遇到不确定结果进入 `UNKNOWN_OUTCOME` 并对账，成功后再创建 Verification Task。

**项目落点：** 旧面试文档中“审批后同步调用 Executor”和“执行状态只在内存”的描述已经滞后，当前代码已实现持久 ExecutionTask、租约、重试和对账。

**高频追问：** 最重要的不变量是什么？业务状态与对应 RoomEvent、Outbox 必须原子提交；高风险操作必须先审批；同一幂等键不能代表两个不同请求。

**避免踩坑：** 不要把 HTTP 202 说成执行成功，也不要把 Executor 返回 200 说成业务已经恢复。

## 第二章 PostgreSQL、事务与并发（5-11）

### 5. 为什么使用 PostgreSQL 作为最终事实来源？

**标准回答：**

RelayOps 的核心数据关系强，而且很多状态必须原子变化。例如审批通过时，需要同时更新 Approval、ToolCall、ExecutionTask、AgentRun、RoomEvent 和 Outbox。PostgreSQL 的事务、约束和行锁很适合维护这些不变量。

Redis Presence 可以通过活跃连接重建，Kafka 消息也可能重复或暂时不可用，所以它们不能单独回答“业务现在处于什么状态”。发生争议或恢复时，应以 PostgreSQL 中的实体状态和 RoomEvent 为准。

第一版还使用 PostgreSQL 承载全文和向量能力，是为了减少系统数量。在没有数据规模和压测证据之前，引入独立向量数据库只会增加同步与运维成本。

**项目落点：** Incident、RoomEvent、Outbox、AgentTask 和 ExecutionTask 都持久化在 PostgreSQL；Redis 当前不可用会影响 Core 启动，但不会丢失历史业务事实。

**高频追问：** PostgreSQL 挂了怎么办？当前核心写链路应停止或失败，不能降级为只写 Redis/Kafka，否则会破坏事实来源唯一性。

**避免踩坑：** “最终事实来源”不等于数据库永不故障，而是所有恢复和冲突裁决都以它的已提交状态为准。

### 6. 项目中的数据库事务主要维护哪些不变量？

**标准回答：**

事务首先保证业务实体与事件一致。例如创建 Incident 时，Incident、Room、成员关系、首个 RoomEvent 和 Outbox 要么全部提交，要么全部回滚，不能出现有 Incident 却没有房间的半成品。

其次保证状态机转换一致。审批通过时，Approval、ToolCall、ExecutionTask 和事件必须一起变化；如果任意一步失败，整个事务回滚，Worker 就不会看到一个没有完整审批依据的任务。

第三个不变量是事件序号与事件记录一致。`rooms.last_seq` 的递增、`room_events` 插入和 Outbox 插入位于同一事务，所以事务失败时序号递增也会回滚。

**项目落点：** `appendEventTx` 统一完成序号递增、RoomEvent 和 Outbox 写入，并被 Incident、消息、审批、执行等多个流程复用。

**高频追问：** 为什么不能事务提交后再补写事件？因为进程可能在两步之间崩溃，造成业务状态已改变但审计事件永久缺失。

**避免踩坑：** 不要说“用了事务就没有并发问题”；事务只提供边界，仍需配合锁、条件更新和唯一约束。

### 7. 默认隔离级别够用吗？项目为什么还要显式加行锁？

**标准回答：**

项目使用 pgx 默认事务选项，对应 PostgreSQL 常见的 `READ COMMITTED`。它能避免脏读，但两个并发事务仍可能读到相同旧状态，再分别做出相互冲突的决定。

因此代码会锁定真正的串行化点。消息写入使用 `FOR UPDATE OF rooms` 锁 Room 行；Incident 转换锁 Incident 行；审批决策锁 Approval 行。后来的事务必须等前一个提交，再读取最新状态。

这里追求的不是把所有事务升级到 `SERIALIZABLE`，而是针对业务不变量锁定最小范围。这样语义更明确，也避免全局提高隔离级别带来的重试和吞吐成本。

**项目落点：** 同房间写入以 Room 行串行化；审批和 Incident 状态转换分别以对应实体行为串行化点。

**高频追问：** 为什么不用 `SERIALIZABLE`？它能发现更多异常，但应用仍必须处理序列化失败重试，而且不能替代业务状态机和唯一约束。

**避免踩坑：** 不要说 `READ COMMITTED` 会自动阻止 Lost Update；是否安全取决于 SQL 是否加锁或带版本条件。

### 8. 消息幂等为什么既要先查询，又要唯一索引？

**标准回答：**

客户端为一次逻辑发送生成 `client_message_id`。服务端在事务中锁定 Room 后，按 `(actor_id, client_message_id)` 查询；如果已存在，就返回原 RoomEvent，并标记 `created=false`，不再分配新序号。

查询改善了业务语义，因为重复请求可以直接得到第一次的结果。但单纯“先查再写”通常存在竞态：两个事务可能都查不到，然后都插入，所以数据库唯一索引仍是最终防线。

当前同一 Room 的请求会被 Room 行锁串行化。不过唯一约束仍然必要，它保护未来代码变化和跨房间重复键；如果触发唯一冲突，应用应读取原记录，而不是让用户盲目重试。

**项目落点：** 唯一索引作用域是 `(actor_id, client_message_id)`，因此不同用户可以使用相同客户端 ID，同一用户则不能把一个 ID 用于两个逻辑消息。

**高频追问：** 如果同一幂等键携带了不同内容怎么办？更严格的设计应保存请求摘要并返回冲突，不能悄悄把第二个请求当成成功。

**避免踩坑：** 不要把幂等说成“请求只会执行一次”；准确表述是重复请求收敛到同一个逻辑结果，不重复产生业务副作用。

### 9. 如何保证同一房间的事件顺序？会不会出现序号空洞？

**标准回答：**

系统只定义同一 `room_id` 内的顺序，不定义全局顺序。写事件时执行 `UPDATE rooms SET last_seq=last_seq+1 RETURNING last_seq`，Room 行锁让并发写入依次获得序号。

数据库还有 `UNIQUE(room_id, room_seq)`，防止同一房间出现重复序号。`last_seq` 更新和 RoomEvent 插入位于同一事务；如果插入失败或事务回滚，序号递增也会回滚，因此正常失败不会留下已提交空洞。

Kafka 以 `room_id` 作为 key，使同一房间消息进入同一分区，但最终业务顺序仍以 PostgreSQL 的 `room_seq` 为准。客户端发现序号缺口时，应按游标回源补拉。

**项目落点：** `ListEvents` 使用 `room_seq > after_seq ORDER BY room_seq` 增量读取；Kafka Outbox 的 `message_key` 也是 Room ID。

**高频追问：** 热点房间怎么办？当前 Room 行会成为串行瓶颈，只有压测证明单房间吞吐不足后，才值得引入独立 Sequencer 或更复杂的分段方案。

**避免踩坑：** 不要声称 Kafka 提供全局顺序，也不要把数据库主键 UUID 当作业务顺序。

### 10. Incident 状态和审批如何防止并发覆盖？

**标准回答：**

客户端读取状态时同时得到 `version`，提交操作时携带 `expected_version`。服务端还会检查当前状态、目标状态、审批是否过期以及操作者权限，版本号不能代替业务合法性校验。

Incident 转换当前会先锁 Incident 行，再比较版本并验证显式状态机。Approval 则既锁定 Approval 行，又在更新条件中检查 `status='PENDING'`、`expires_at>now()` 和 `version=expected_version`。

如果条件不满足，接口返回冲突，客户端重新读取最新状态后再决定。这样不会在用户思考期间长期持有数据库事务，也不会让两个审批者都覆盖对方的决定。

**项目落点：** 当前审批通过还会原子创建 ExecutionTask，因此并发重复审批不会生成多个任务；`tool_call_id` 上的唯一约束也是额外防线。

**高频追问：** 这是乐观锁还是悲观锁？业务 API 使用版本检查表达乐观并发控制，但当前实现同时使用短事务行锁来串行化数据库临界区。

**避免踩坑：** 不要笼统回答“项目只用了乐观锁”；当前代码是版本条件、状态条件、行锁和唯一约束的组合。

### 11. 如何控制数据库锁竞争和死锁风险？

**标准回答：**

第一原则是让事务尽量短：在事务中只做必要查询和写入，不等待用户输入，也不进行 Kafka 发布、模型调用或 Executor HTTP 调用。外部调用一旦变慢，会延长持锁时间并拖垮连接池。

第二原则是固定锁顺序并锁最小范围。例如房间事件统一先锁 Room，再分配序号；任务领取只锁候选任务。多个流程如果以不同顺序锁相同实体，就可能产生死锁。

第三原则是把死锁和序列化失败当成可恢复错误。PostgreSQL 会中止其中一个事务，应用需要在有限次数内重试，并记录锁等待、死锁次数、事务时长和连接池耗尽等指标。

**项目落点：** Store 连接池当前上限为 20；热点 Room、长事务或 Worker 扫描不当都可能快速放大连接池压力，需要通过真实 PostgreSQL 并发测试验证。

**高频追问：** `SKIP LOCKED` 能解决死锁吗？它适合任务队列跳过已锁任务，但不是通用死锁解决方案，也不适合必须严格读取某一行的业务更新。

**避免踩坑：** 不要通过无限增大连接池掩盖慢事务；这可能把压力转移到 PostgreSQL，反而增加锁竞争。

## 第三章 Kafka 与分布式一致性（12-18）

### 12. 项目为什么使用 Kafka？它负责什么、不负责什么？

**标准回答：**

Kafka 用于把房间事件、Agent 触发、索引和通知等异步处理与在线请求解耦。它适合削峰、重试、按 Consumer Group 扩展，并为下游提供可重放的事件流。

Kafka 不负责保存 RelayOps 的最终业务状态。消费者可能落后，消息也可能重复；查询 Incident 当前状态时，应读取 PostgreSQL，而不是根据某个消费者的内存状态推断。

同步 RPC 适合登录、权限检查和必须立即返回的查询；Kafka 适合允许最终一致、需要异步扩展的工作。是否异步化取决于业务语义，不是“用了 Kafka 就更高级”。

**项目落点：** 当前仓库实现了 RoomEvent Outbox 到 Kafka/Redpanda 的发布链路，并由独立 `event-consumer` 使用 Consumer Group 消费主 Topic/Retry Topic。Consumer 在同一 PostgreSQL 事务内写 `inbox_messages` 和 `room_event_projections`，成功后手动提交 Offset；异常消息进入 Retry，超过 3 次进入 DLQ。

**高频追问：** 为什么本地用 Redpanda？它兼容 Kafka API，能降低本地演示成本，但不能据此声称已经验证大规模 Kafka 集群运维能力。

**避免踩坑：** 不要声称 Kafka 已驱动所有异步工作；AgentTask 和 ExecutionTask 当前主要由 PostgreSQL 任务表及 Worker 驱动。

### 13. 直接“写数据库再发 Kafka”有什么问题？

**标准回答：**

如果先提交数据库，再发布 Kafka，进程可能在两步之间崩溃。此时业务状态已经成功，但下游永远收不到事件，单纯重启进程也不知道该补发什么。

如果先发 Kafka，再写数据库，也存在对称问题：Kafka 已有消息，但数据库事务失败，下游看到一个实际上不存在的业务事实，也就是幽灵事件。

跨 PostgreSQL 和 Kafka 做普通本地事务无法消除这个窗口。项目接受最终一致性，因此选择 Transactional Outbox，把“需要发布”先变成数据库中的可靠事实，再异步发送。

**项目落点：** RoomEvent 和对应 Outbox 使用相同事件 ID，在一个 PostgreSQL 事务中提交；独立 Relay 扫描 Outbox。

**高频追问：** 为什么不用 XA 或两阶段提交？跨资源协调会增加可用性和运维复杂度，而该场景用本地事务、至少一次投递和幂等消费更容易解释和恢复。

**避免踩坑：** 不要说 Outbox 消除了所有不一致；它主要消除数据库已提交但发布意图永久丢失的窗口，重复发布仍然存在。

### 14. Transactional Outbox 在项目中是怎么工作的？

**标准回答：**

业务事务写入 RoomEvent 时，同时插入一条 `outbox_messages`，其中包含事件 ID、主题、Room ID 作为 message key、payload 和 trace header。只有整个事务提交后，Relay 才能看到这条消息。

Relay 周期性领取 `PENDING` 或租约过期的 `PROCESSING` 消息，把它们发布到 Kafka。发布成功后标记为 `PUBLISHED`；失败则设置下一次可用时间，超过最大尝试次数进入 `DEAD`。

因此 Core 在数据库提交后即使崩溃，Outbox 仍然存在，Relay 恢复后可以继续处理。这里保证的是发布意图不因进程崩溃而丢失，不保证消息只出现一次。

**项目落点：** Relay 每 500 毫秒扫描一次，批量上限 100，租约 30 秒，最多尝试 8 次；当前失败退避固定为 5 秒。

**高频追问：** 轮询和 CDC 怎么选？轮询实现简单、便于理解和测试；规模增大后可评估 CDC，但需要承担日志解析、位点和运维复杂度。

**避免踩坑：** 不要说进入 Outbox 就一定最终发布；`DEAD`、长期 Kafka 故障或缺失运维处置都会阻止最终送达。

### 15. Outbox 为什么仍然会重复？系统是什么投递语义？

**标准回答：**

最典型的故障窗口是 Relay 已经成功把消息写入 Kafka，但还没有把 Outbox 标记为 `PUBLISHED` 就崩溃。重启或租约过期后，这条记录会再次被领取并再次发布。

反过来，如果为了避免重复而先标记 `PUBLISHED` 再发 Kafka，进程可能在标记后、发送前崩溃，造成永久漏发。因此在普通 Outbox 方案中，应优先接受重复并要求消费者幂等。

准确语义是至少一次发布，而不是端到端 Exactly Once。业务效果是否重复，还取决于消费者是否把去重记录与业务副作用放在同一个本地事务中。

**项目落点：** Outbox ID 直接使用 RoomEvent ID，可作为消费者去重键；Kafka Writer 使用同步发送和 `RequireAll`，但这仍不能关闭“发送成功、状态未更新”的窗口。

**高频追问：** Kafka 幂等 Producer 能否解决？它只能覆盖特定 Producer 会话和重试场景，不能自动把 PostgreSQL 状态更新与业务消费者副作用纳入同一个端到端事务。

**避免踩坑：** 禁止声称“Outbox + Kafka 就是 Exactly Once”；最多应说“至少一次投递，配合幂等消费使业务效果收敛”。

### 16. Relay 为什么使用 `FOR UPDATE SKIP LOCKED` 和租约？

**标准回答：**

多个 Relay Worker 同时扫描时，`FOR UPDATE SKIP LOCKED` 让每个 Worker 跳过别人正在领取的记录，从而并行认领不同消息，而不是全部阻塞在第一条任务上。

认领事务会把消息更新为 `PROCESSING`，记录 `locked_by`、`locked_at` 并增加 `attempts`。事务提交后才执行 Kafka 发布，避免在持有数据库行锁期间等待外部网络。

如果 Worker 崩溃，超过租约的 `PROCESSING` 消息可以重新领取。状态更新带 `locked_by` 条件，能降低过期 Worker覆盖新 Worker 状态的风险，但无法阻止一个已经超时的旧 Worker继续向 Kafka 发布，所以消费者仍必须去重。

**项目落点：** 当前租约为 30 秒，没有续租；若 Kafka 调用超过租约，可能出现两个 Worker 先后发布同一消息。

**高频追问：** 租约多长合适？应大于正常发布延迟的高分位并留余量；长任务需要续租或 fencing token，同时仍要保留幂等。

**避免踩坑：** 不要说 `SKIP LOCKED` 保证绝不重复领取；租约过期和旧 Worker 继续运行都会产生重复窗口。

### 17. Inbox 如何实现幂等消费？当前实现还缺什么？

**标准回答：**

消费者收到事件后，以 `(consumer_name, event_id)` 插入 Inbox。主键冲突说明这个消费者已经处理过该事件，可以确认消息但不再重复业务副作用。

正确实现必须把“插入 Inbox”和“修改消费者自己的业务表”放在同一个本地事务中。否则先写 Inbox 后业务失败会永久跳过，先执行业务后写 Inbox 又可能在崩溃后重复副作用。

数据库事务提交后再提交 Kafka Offset。若事务成功但 Offset 提交前崩溃，消息会重新投递，但 Inbox 会识别为重复，因此业务结果保持不变。

**项目落点：** 当前仓库的 `event-consumer` 已将 Inbox 插入和 `room_event_projections` 投影放在同一 PostgreSQL 事务中，并在事务成功后调用 `CommitMessages`。`TryBeginInbox` 仍保留为通用原语，投影路径使用同事务实现避免中间状态。

**高频追问：** 外部 HTTP 副作用能否与 Inbox 同事务？不能；需要目标系统支持幂等键，或者引入本地状态机、Outbox 和对账处理不确定结果。

**避免踩坑：** 幂等消费闭环已经实现，但仍不能声称端到端 Exactly Once；Offset 提交前崩溃仍会重复投递，只是 Inbox 让业务效果收敛。

### 18. Kafka/Outbox 链路如何处理顺序、积压和失败恢复？

**标准回答：**

顺序方面，以 `room_id` 作为 Kafka key，让同一房间进入同一 Partition；Kafka 只保证 Partition 内顺序。真正的业务游标仍是 PostgreSQL 的 `room_seq`，消费者需要按事件 ID 去重，并能识别序号缺口。

积压方面，需要观察最老 `PENDING` 消息年龄、各状态数量、发布延迟、失败率、尝试次数和 `DEAD` 数量，而不只是 Kafka Consumer Lag。Outbox 表还需要归档或清理已发布记录，避免索引和扫描成本持续增长。

故障恢复应覆盖三个窗口：数据库提交后、Kafka 发布前崩溃要能补发；Kafka 成功后、Outbox 标记前崩溃要能承受重复；消费者业务事务提交后、Offset 提交前崩溃要能通过 Inbox 去重。只有把这三个实验跑通，才能证明设计语义。

**项目落点：** 当前 Consumer 已实现 Retry Topic、最多 3 次重试和 DLQ；仍缺 DLQ 告警、人工重放接口、已发布记录归档、延迟重试和真实 Kafka Consumer 故障实验。

**高频追问：** `DEAD` 后能否直接重放？需要先确认失败原因和消费者幂等能力，再保留原事件 ID进行受控重放，并记录操作者、原因和结果。

**避免踩坑：** 不要把“有重试”说成“最终一定成功”，也不要用单元测试替代真实 PostgreSQL、Kafka、进程崩溃和并发条件下的集成验证。

## 第四章 任务队列、租约与幂等（19-26）

### 19. `SKIP LOCKED` 如何支持多个 Worker 并发消费？

**标准回答：**

多个 Worker 轮询同一张任务表时，普通 `FOR UPDATE` 会让后面的 Worker 等待前一个事务，容易形成锁队列。`FOR UPDATE SKIP LOCKED` 会直接跳过已锁定的任务，让每个 Worker 领取不同记录，提高并行度。

领取动作必须在一个短事务里完成：选中候选任务，同时把它更新为 `LEASED`，写入 `lease_owner`、`lease_until` 并增加 `attempt`，然后马上提交。真正的远程调用不能放在持锁事务里，否则数据库连接和行锁会长期占用。

`SKIP LOCKED` 只解决“领取瞬间不撞车”，不保证 Worker 领取后永不崩溃，也不提供 Exactly Once。事务提交后数据库行锁就释放了，后续依靠 Lease、所有权校验和业务幂等处理崩溃与重复执行。

**项目落点：**

Phase 13 的 `execution_tasks` 通过 `FOR UPDATE SKIP LOCKED` 领取 `PENDING`、可重试或租约过期的任务；审批事务已经异步写入 `ExecutionTask=PENDING`，不再同步执行。当前 Worker ID 是固定字符串，真正部署多个 Core 时应改成实例级唯一 ID，否则所有权隔离不够清晰。

**高频追问：**

为什么还要 `ORDER BY`？它提供大致的可预测性和公平性，例如按 `available_at` 领取；但高并发下被锁记录会被跳过，所以不能承诺严格 FIFO。

**避免踩坑：**

不要说 `SKIP LOCKED` 能保证任务只执行一次。它只避免领取事务互相等待，端到端仍然是至少一次语义。

### 20. 什么是 Lease，为什么任务队列需要它？

**标准回答：**

Lease 是有过期时间的任务所有权。Worker 领取任务后只在 `lease_until` 之前拥有处理和提交结果的资格，而不是永久占有任务。

如果 Worker 正常完成，就携带任务 ID 和 `lease_owner` 更新结果；如果 Worker 崩溃，没有机会主动释放任务，租约过期后其他 Worker 可以重新领取。这样既避免并发处理，也避免任务永久卡死。

提交结果时必须再次检查状态、所有者和租约是否仍有效。旧 Worker 即使网络恢复，也不能覆盖新 Worker 已经完成的结果；不过它可能已经触发外部副作用，所以目标操作仍需幂等或使用 Fencing Token。

**项目落点：**

Phase 13 的执行任务领取后进入 `LEASED`，默认租约 30 秒；完成时要求任务仍为 `LEASED`、`lease_owner` 匹配且租约未过期。最后一次尝试的 Lease 过期后会被 Reaper 转为 `DEAD`，不会永久停在 `LEASED`。

**高频追问：**

Lease 和数据库行锁有什么区别？行锁只活在短事务内；Lease 是持久化的逻辑锁，可以跨事务、跨进程并在崩溃后自动过期。

**避免踩坑：**

不要只写一个 `processing=true`。没有过期时间和所有权校验，Worker 崩溃后任务会永久丢失处理机会。

### 21. Lease 应该多长？什么时候需要 Heartbeat？

**标准回答：**

Lease 太短，正常任务还没执行完就可能被其他 Worker 重新领取，增加重复副作用；Lease 太长，Worker 崩溃后的恢复时间又会变慢。因此一般以任务耗时 P99、网络抖动和调度延迟为依据，再留安全余量。

耗时短且上界稳定的任务，可以使用固定 Lease。耗时长或波动很大的任务，应由 Worker 周期性发送 Heartbeat 续租，续租间隔通常明显短于 Lease，例如 Lease 为 30 秒、每 10 秒续一次。

Heartbeat 只能由当前所有者在租约未过期时续约。一旦续租失败或发现租约已过期，Worker 应停止后续工作，尤其不能继续提交外部写操作；长任务还应配合取消、Deadline 和 Fencing Token。

**项目落点：**

AgentTask 已支持 `heartbeat_at` 和 Heartbeat 续租，并要求 `worker_id` 匹配。ExecutionTask 当前使用固定 30 秒 Lease，没有续租接口，适用于目前耗时较短的演示执行；若工具执行可能超过 30 秒，应补充 Heartbeat 或拆成可恢复阶段。

**高频追问：**

为什么不把 Lease 直接设成一小时？这会让宕机任务最坏一小时后才恢复，显著拉高恢复时间，也掩盖任务耗时失控。

**避免踩坑：**

不要凭感觉设置 Lease，也不要认为 Heartbeat 成功就证明 Worker 健康；数据库、Worker 和目标系统可能处于不同故障状态。

### 22. 幂等是什么？跨服务幂等如何实现？

**标准回答：**

幂等不是“请求不会重复”，而是同一个逻辑请求执行多次，最终只产生一次业务效果，并返回一致结果。调用方为一次逻辑操作生成稳定的 Idempotency Key，超时重试时必须复用，不能每次生成新 Key。

服务端保存“幂等键、规范化请求摘要、执行状态和结果”。相同 Key、相同请求应返回原结果；相同 Key、不同请求必须拒绝，通常返回 409，防止调用方误复用 Key。

跨服务时每一层都要传递同一个业务幂等键，而且最终产生副作用的目标服务必须有持久去重。中间层缓存只能减少重复调用，不能替代目标侧唯一约束；幂等记录和副作用最好处于同一事务边界。

**项目落点：**

Phase 13 的 Executor 使用挂载卷中的原子 JSON 账本持久化结果：相同 Key 和请求 SHA 返回 Replay，不同 SHA 返回 409；它还把 Key 传给 demo-order。账本通过临时文件加原子重命名写入，但当前仍是单文件、单实例方案，多副本生产部署应改为共享数据库或其他具备唯一约束的存储。

**高频追问：**

幂等键应保存多久？至少覆盖调用方最大重试和对账窗口；高风险操作通常需要更长审计周期，过早删除会让迟到重试再次产生副作用。

**避免踩坑：**

不要把幂等实现成单纯的“查一下再执行”。并发请求会同时查不到，必须有唯一约束、串行化点或原子写入。

### 23. 什么是 `UNKNOWN_OUTCOME`，为什么不能直接重试？

**标准回答：**

`UNKNOWN_OUTCOME` 表示调用方不知道操作最终是否成功。典型情况是请求已经发送，但发生网络超时、Executor 返回 5xx，或者成功响应在传输、解析阶段丢失。

超时只说明“我没拿到确定结果”，不说明“对方没执行”。如果直接按失败重试，第一次可能已经产生副作用，第二次又执行一次；如果直接标成功，同样可能掩盖真实失败。

正确做法是把它作为独立状态持久化，暂停盲目重试，然后按 Idempotency Key 查询 Executor 或最终目标的执行记录。查到成功就收敛为成功；查到明确失败才失败；暂时查不到则继续延迟对账、告警或人工介入。

**项目落点：**

Phase 13 已将网络错误、Executor 5xx 和成功响应解析失败归为 `UNKNOWN_OUTCOME`。Core Reconciler 会查询 Executor 账本；账本未命中时，Executor 继续查询目标服务的幂等记录，覆盖“目标副作用成功，但 Executor 写 JSON 账本前崩溃”的窗口。

**高频追问：**

查询不到是否代表没执行？不一定，可能是对账服务不可用或记录尚未可见；只有目标协议能给出权威的“未执行”证明时，才适合重新发起。

**避免踩坑：**

不要把所有 5xx 都当普通可重试失败。对于可能已经接收并执行的写请求，5xx 同样可能是不确定结果。

### 24. Checkpoint 和幂等分别解决什么问题？

**标准回答：**

Checkpoint 解决“从哪里继续”。长流程完成一个阶段后持久化状态，Worker 崩溃并重新领取任务时，可以从最近阶段恢复，减少重复计算。

幂等解决“重复执行会不会产生重复效果”。Checkpoint 保存成功后响应可能丢失，或者某阶段完成副作用后尚未来得及保存 Checkpoint，所以恢复时仍可能再次进入同一阶段。

因此两者必须组合：Checkpoint 应包含阶段、状态哈希、图和 Skill 版本；每个有副作用的节点还要使用稳定幂等键。只读阶段可以接受整段重跑，写阶段则必须有去重、唯一约束或对账。

**项目落点：**

项目的 AgentTask 会返回最新 PostgreSQL Checkpoint，并按 `PLAN`、`INVESTIGATE`、`AGGREGATE` 等阶段恢复；同一任务和阶段若状态 SHA 不同会报冲突。ExecutionTask 的 `execution_attempts` 主要是尝试审计，不是工具内部 Checkpoint；工具副作用依靠 Idempotency Key 和 Executor JSON 账本保护。

**高频追问：**

能否在任意代码行做 Checkpoint？理论上可以，但状态兼容、存储量和恢复复杂度很高；本项目选择业务阶段边界，允许无副作用的阶段内部重跑。

**避免踩坑：**

不要说“有 Checkpoint 就不会重复执行”。崩溃可能发生在副作用完成与 Checkpoint 提交之间。

### 25. 数据库任务队列和 Kafka 应该怎么选？

**标准回答：**

数据库任务队列适合需要强业务事务的工作：创建业务状态和创建任务可以在同一个本地事务提交，也方便查询状态、取消任务、做 Lease、重试和人工运维。缺点是轮询和热点会增加数据库压力，吞吐与分区扩展能力不如 Kafka。

Kafka 适合高吞吐事件流、多个独立消费者、长时间保留和回放。它擅长“某件事发生了”的事件分发，但单条消息的可见性、Lease、任意状态查询和业务事务关联通常需要额外设计。

两者不是二选一。常见组合是 PostgreSQL 保存任务和状态事实，Transactional Outbox 把事件可靠发布到 Kafka；Kafka 可以唤醒 Worker 或分发事件，但不必成为任务状态的唯一来源。

**项目落点：**

Phase 13 的安全执行使用 PostgreSQL `execution_tasks`，因为审批、ToolCall、ExecutionTask 和 `execution.requested` 必须原子提交。项目的 RoomEvent 通过 Outbox/Redpanda 做事件分发；当前执行 Worker 仍按数据库轮询，不依赖 Kafka 才能恢复任务。

**高频追问：**

什么时候应迁移到 Kafka 消费任务？当吞吐、消费者解耦或跨地域事件流需求明显超过数据库轮询能力时；但仍需补齐幂等、状态查询、重试和取消语义。

**避免踩坑：**

不要简单说“Kafka 性能高，所以一定更好”，也不要把 Kafka Offset 当成完整业务状态机。

### 26. 什么是 Fencing Token，为什么仅检查 Lease 还不够？

**标准回答：**

Fencing Token 是任务每次成功领取时单调递增的世代号，例如 `lease_version=42`。Worker 调用下游时携带该 Token，下游只接受比已见 Token 更新或相等的请求，拒绝旧世代写入。

原因是旧 Worker 可能在 Lease 过期后仍然运行：它可能经历了长时间 GC、网络分区或暂停。数据库能拒绝它提交任务状态，却无法自动撤销它已经发给外部系统的写请求。

因此 Lease 解决“谁现在有资格”，Fencing Token 解决“下游如何拒绝过期拥有者”。如果下游不支持 Fencing，至少要有强幂等键、前置条件检查和对账，但保护能力弱于真正的世代校验。

**项目落点：**

当前 ExecutionTask 会增加 `attempt`，完成时检查 `lease_owner` 和 `lease_until`，但并未把单调 Fencing Token 传给 demo-order，所以还不是真正的端到端 Fencing。当前主要依赖 Idempotency Key、请求 SHA、目标版本前置条件和对账降低风险。

**高频追问：**

UUID 能否作为 Fencing Token？UUID 可标识 Owner，但不能比较新旧；Fencing Token 必须具有单调顺序，通常由数据库序列或任务版本生成。

**避免踩坑：**

不要把 `lease_owner`、随机 Token 或幂等键直接称为 Fencing Token。它们分别解决身份、去重问题，不一定能拒绝迟到的旧写入。

## 第五章 WebSocket、Redis 与网络（27-32）

### 27. 为什么 WebSocket 不能当作可靠消息系统？

**标准回答：**

WebSocket 提供双向长连接，但不持久保存消息。网络断开、进程重启、代理切换和发送队列溢出，都可能让客户端没有收到某条推送。

即使服务端 `Write` 成功，也通常只能说明数据交给了本机协议栈，不能证明客户端业务层已经处理。若要端到端确认，还要增加消息 ID、ACK、重试和持久化，实际上是在 WebSocket 之上重新实现消息协议。

更稳妥的边界是：数据库事件日志保存业务事实，WebSocket 只做低延迟通知。客户端发现断线或序号缺口后，通过持久化 API 补拉。

**项目落点：**

项目 ADR 明确 WebSocket 是尽力实时投递，PostgreSQL `RoomEvent` 才是事实来源。每条事件有 `room_seq`，本地 Hub 只负责推送，不承担离线消息存储。

**高频追问：**

为什么不用 Redis Pub/Sub 保证可靠？Pub/Sub 适合低延迟广播，但订阅者离线时不会保留历史；恢复仍需依赖 PostgreSQL 游标或使用具备持久日志的系统。

**避免踩坑：**

不要把 TCP 的可靠字节流等同于业务消息可靠送达。连接断开后，双方无法仅凭 TCP 判断最后一条业务消息是否已处理。

### 28. WebSocket 断线后如何恢复消息？

**标准回答：**

客户端为每个 Room 保存最后连续处理的 `room_seq`。重连时携带 `after_seq`，服务端按序返回更大的事件，客户端按 `event_id` 去重并推进连续游标。

为了缩小“补历史与开始实时订阅”之间的竞态，服务端应先注册实时订阅，再读取历史。历史和实时事件可能重复或短暂乱序，因此写循环仍要按序号去重；发现缺口时暂停推进游标并再次补拉。

补拉需要分页和上限，避免长时间离线的客户端一次拉取无限数据。若历史已超过保留期，应返回明确错误，要求客户端拉取快照后再从新的游标继续。

**项目落点：**

当前 `/ws` 接受 `after_seq`，先在本地 Hub 订阅，再分批读取最多 1000 条历史；写循环忽略不大于当前游标的事件。列表 API 也支持 `after_seq`，但客户端完整的缺口检测、持久游标和超大积压快照策略仍需继续完善。

**高频追问：**

为什么不能先补历史再订阅？补拉完成到订阅建立之间可能正好产生新事件，从而形成永久缺口。

**避免踩坑：**

不要只按到达顺序展示，也不要收到较大序号就直接推进游标；否则中间缺失事件可能被永久跳过。

### 29. WebSocket 如何处理慢消费者？

**标准回答：**

每个连接都要有有界发送队列，业务线程只负责非阻塞投递，由单独写协程串行写 Socket。这样一个客户端网络变慢时，不会直接阻塞业务请求或其他连接。

队列满时必须明确选择策略：瞬时 Presence 可以丢弃；可靠业务事件可以中断实时流并让客户端补拉；长期慢消费者应主动断开。不能无限扩容队列，因为它只会把网络背压转换成内存泄漏和更高延迟。

队列大小应根据事件大小、允许突发、连接数和恢复能力压测决定，同时观察队列深度、淘汰次数、写超时、内存和 GC。断开只是隔离故障，业务事实仍由持久事件日志保存。

**项目落点：**

当前每个 Subscription 使用容量 128 的队列，Publish 非阻塞；队列满会关闭该订阅。Socket 写超时为 5 秒，客户端随后可按 `room_seq` 补拉，因此慢消费者不会拖垮整个 Hub。

**高频追问：**

为什么不让 Publish 等待队列空闲？一个慢客户端会把局部网络问题传播到房间广播甚至 HTTP 请求，抬高全局尾延迟。

**避免踩坑：**

不要只回答“把队列调大”。队列越大只是允许积压更久，也会增加内存占用和消息新鲜度延迟。

### 30. Redis 在项目中是什么角色？故障时会怎样？

**标准回答：**

Redis 当前保存带 TTL 的 Presence，也就是用户、连接、Gateway 和 Epoch 等短期路由信息。Presence 是派生状态，可以由活跃连接重建，不是消息、审批和执行记录的最终事实来源。

Redis 数据丢失会让在线状态暂时不准，Presence 会随着连接续租逐步恢复；Redis 不可用时，历史消息和执行状态仍保存在 PostgreSQL。不过当前 Core 启动时会强制 Ping Redis，因此 Redis 故障会阻止新实例启动，运行中续租也会失败。

生产策略取决于 Presence 是否属于关键能力：可以将登录和历史查询降级保留，同时关闭在线状态和精准路由；也可以把 Redis 设为强依赖并通过主从、Sentinel 或 Cluster 提升可用性。无论哪种方式，都要监控错误率和 TTL 续租失败。

**项目落点：**

项目使用 45 秒 Presence TTL，Pong 时续期；Compose 中 Redis 开启 AOF，但这不改变 Presence 可重建的业务边界。当前 `Remove` 直接按连接 ID 删除，Epoch 主要是为未来多 Gateway 的延迟清理隔离预留。

**高频追问：**

为什么 Presence 必须有 TTL？异常断线时服务端可能没有机会显式删除，TTL 能最终清除僵尸在线记录。

**避免踩坑：**

不要说“Redis 挂了系统完全没影响”，当前启动路径确实强依赖 Redis；也不要因为开启 AOF 就把 Redis 当作业务事实库。

### 31. 多个 Core 实例下，WebSocket 推送如何工作？

**标准回答：**

当前进程内 Hub 只能看到本实例连接。如果 API 请求落在 Core A，而目标用户连接在 Core B，A 的本地 `Publish` 无法通知 B，所以仅增加 Core 副本并不能自动获得正确的实时广播。

一种方案是 RoomEvent 与 Outbox 提交后发布 Kafka，再由各 Gateway 接收并查询本地订阅。若所有 Gateway 都需要看到每条事件，不能把它们简单放进同一个普通 Consumer Group，因为一条消息只会分给其中一个成员。

可以让每个 Gateway 使用独立消费组，也可以通过 Redis Presence 找到持有连接的 Gateway，再由 Dispatcher 定向路由；Redis Pub/Sub 也可用于低延迟广播。无论采用哪种方式，跨实例广播都只负责实时性，重复、乱序和漏推仍由 `room_seq` 补拉协议兜底。

**项目落点：**

当前 Hub 仍在各 Core 进程内，但已通过 Redis Pub/Sub 将事件广播到其他 Core，且用 origin 字段防止回环；Presence 仍是可重建状态，可靠恢复依赖 PostgreSQL 的 `room_seq` 补拉。当前还没有独立 Realtime Gateway，也没有把 Kafka Consumer 作为实时广播事实来源。

**高频追问：**

加负载均衡 Sticky Session 是否足够？它能让同一客户端尽量回到原实例，但不能让其他 Core 产生的事件自动到达该实例，也不能覆盖实例宕机后的恢复。

**避免踩坑：**

不要让所有 Gateway 共用一个消费组后声称完成广播；那是负载分摊，不是每实例广播。

### 32. TCP Keepalive、业务心跳和 WebSocket Ping/Pong 有什么区别？

**标准回答：**

TCP Keepalive 是操作系统层的空闲连接探测，默认周期往往很长，主要用于发现失效对端，不了解用户身份、订阅和业务状态。它不能替代应用层的 Presence 续租。

WebSocket Ping/Pong 是协议层控制帧。服务端定期发 Ping，客户端自动或主动回 Pong；服务端收到 Pong 后刷新读 Deadline，可以更快发现半开连接，也能把连接活性映射到 Presence TTL。

业务心跳则可以携带设备、会话世代、最后游标等业务信息，但协议和安全成本更高。一般优先使用标准 Ping/Pong 做连接保活，只有需要额外业务语义时才增加自定义心跳；间隔还要考虑代理空闲超时、移动网络耗电和抖动。

**项目落点：**

当前 Core 每 20 秒发送 WebSocket Ping，写 Deadline 为 5 秒，读 Deadline 为 60 秒；收到 Pong 后刷新 60 秒读 Deadline并续租 Redis Presence。Presence TTL 是 45 秒，因此正常 Pong 周期可覆盖续租，但生产上仍应通过压测验证代理、调度暂停和网络抖动下的安全余量。

**高频追问：**

为什么只发 Ping 不设置读超时不够？对端不响应时连接可能长期占用资源；必须让 Pong 更新 Deadline，并在超时后关闭连接和清理 Presence。

**避免踩坑：**

不要混淆三层机制，也不要把心跳间隔设得过短。过于频繁会增加连接数放大后的 CPU、带宽和移动端耗电。

## 第六章 Agent 编排与可靠性（33-40）

### 33. 为什么使用 Specialist，而不是一个大 Agent？

**标准回答：**

故障调查天然可以拆成指标、日志、发布记录和 Runbook 等不同证据域。每个 Specialist 只处理一个受限上下文，并返回统一的 `InvestigationResult`，这样更容易单独设置工具权限、超时、预算和评测指标。

相比一个拥有全部工具的大 Agent，这种设计缩小了上下文和权限范围，也允许多个只读调查分支通过 `asyncio.gather` 并行执行。某个分支失败时，其他证据仍然可用，不必让整次调查失败。

但 Specialist 不是越多越好。多分支会增加状态合并、延迟和模型调用成本；短任务、工具很少或强顺序依赖的场景，更适合单 Agent 或确定性工作流。当前项目默认使用 deterministic planner/reasoner，重点验证系统编排，而不是宣称多 Agent 一定更智能。

**项目落点：** `Supervisor` 根据 Skill Manifest 将 `query_metrics`、`query_logs`、`query_deployments`、`query_topology` 和 `search_runbooks` 路由给受限 Specialist，并统一聚合为 `InvestigationResult`；Topology 专家输出依赖调用边，最终进入 Evidence Ledger。

**高频追问：** 什么时候退回单 Agent？当任务简单、共享上下文很多、并行收益低于额外延迟与成本时。

**避免踩坑：** 不要把“Agent 数量多”当作架构先进性的证明，也不要声称当前每个 Specialist 都使用独立大模型。

### 34. Agent 的四个阶段分别做什么？

**标准回答：**

第一阶段是 `PLAN`。Coordinator 通过确定性 Skill Router 选择 Skill，再依据 Skill Manifest 的工具白名单、证据要求和预算生成调查计划。当前不是让模型自由规划任意工具。

第二阶段是 `INVESTIGATE`。系统为指标、日志、发布和 Runbook 等调查任务构造受治理的 ToolCall，并用 `asyncio.gather` 并发执行。每次调用都要经过注册检查、权限、Schema、资源范围、Deadline 和预算校验。

第三阶段是 `AGGREGATE`。系统确定性地合并 Evidence、按 ID 去重、识别冲突，并检查 Skill 要求的证据类型是否缺失。第四阶段是 `DIAGNOSE`，Reasoner 只能基于聚合证据生成结构化 Diagnosis；若存在冲突、缺失或失败分支，就降低置信度并禁止提出写操作。

**项目落点：** 当前四阶段由自研 Python asyncio 编排实现，阶段名为 `PLAN → INVESTIGATE → AGGREGATE → DIAGNOSE`，持久 Worker 可在阶段间保存 Checkpoint。

**高频追问：** 为什么聚合和诊断要分开？因为证据校验、去重和冲突检测应由确定性逻辑完成，不能依赖模型自行判断输入是否合法。

**避免踩坑：** 稳定四阶段路径来自自研 asyncio 编排；`dynamic_graph.py` 中的候选路径才是 LangGraph StateGraph。面试时要说明两条路径的职责和迁移阶段。

### 35. 单个 Specialist 部分失败时如何处理？

**标准回答：**

每个 Specialist 在自己的异常边界内调用工具和 Reasoner。工具超时、策略拒绝或推理失败时，该分支返回 `PARTIAL`、置信度 0 和 `remaining_questions`，而不是把异常传播到所有并行分支。

Aggregator 仍然合并成功分支返回的证据，同时保留失败分支和缺失证据。最终 Diagnosis 会暴露 limitations，并在证据不足或冲突存在时把置信度压低、建议转人工，不会伪装成完整结论。

部分失败不等于任何场景都可继续。普通调查可以降级，但涉及回滚或恢复确认时必须检查必要证据；缺少关键指标、发布记录或验证样本时应 fail closed。整次 Run 超过统一 Deadline 则进入 `TIMED_OUT`。

**项目落点：** `_specialist` 捕获分支异常；`AGGREGATE` 计算 `missing_required_evidence` 和 conflicts；`DIAGNOSE` 在存在限制时清空 `proposed_tool`。

**高频追问：** Metrics 分支失败但其他证据都支持回滚怎么办？可以输出诊断假设，但不能自动进入高风险执行，应等待关键指标恢复或人工确认。

**避免踩坑：** 不要只说“异常被捕获”；必须说明不完整性如何进入状态、置信度和后续执行门禁。

### 36. 如何减少幻觉并让诊断可审计？

**标准回答：**

第一层是证据约束。工具返回结构化 `Evidence`，包含 `evidence_id`、来源、时间、内容和 attributes；聚合逻辑按 ID 处理原始证据，不让模型重写证据事实。

第二层是输出约束。真实模型模式使用 Pydantic 结构化输出，最终 Diagnosis 只能引用当前证据集合中的 ID，引用集合之外的证据会直接报错。证据缺失、冲突和未完成分支会进入 limitations，并触发降置信度和禁止写操作。

第三层是可追踪性。系统记录 Run、Step、Tool Invocation、模型与 Prompt 版本、输入输出摘要哈希、Token、延迟和策略决策。需要注意，结构化输出和审计只能提高可控性与可回放性，不能证明结论天然正确，仍需来源质量、离线评测和人工复核。

**项目落点：** `OpenAIReasoner` 校验证据引用并写模型审计；`GovernedTools` 记录允许或拒绝的调用；当前默认 `DeterministicReasoner` 保证离线结果可复现。

**高频追问：** 是否保存完整 Prompt 和日志？不应默认全量保存敏感内容，可保存版本、哈希、脱敏摘要，并按安全策略控制原文保留。

**避免踩坑：** 不要回答“优化 Prompt 就能消除幻觉”，也不要把 Citation Correctness 等同于根因正确。

### 37. 为什么默认使用 deterministic Reasoner？

**标准回答：**

deterministic Reasoner 让项目在没有 API Key、网络或模型额度时仍能完整运行。相同 Fixture 会得到稳定结果，便于验证编排、治理、审批、Checkpoint 和状态转换。

它还把“系统是否正确”和“模型推理是否优秀”分开。确定性模式适合单元测试、集成测试和演示；可选的 OpenAI Reasoner 才用于验证真实模型的结构化推理与证据约束。

其局限也必须明确：规则输出不代表真实模型质量，当前 deterministic eval 的准确率不能写成生产 LLM 准确率。生产模型上线前仍要用固定数据集、多次采样、真实延迟与成本进行评测。

**项目落点：** `InvestigationGraph` 在未注入 Reasoner 时默认创建 `DeterministicReasoner`；真实模型通过同一 `Reasoner` 接口替换。

**高频追问：** deterministic 模式是否还算 Agent？它验证的是 Agent 系统的规划、工具调用和状态闭环，但不能证明开放式推理能力。

**避免踩坑：** 不要把 Fixture 上的 100% 指标宣传为模型效果。

### 38. Deadline、Tool Budget 和 Token Budget 如何设计？

**标准回答：**

Deadline 限制整次 Run 的最长时间，同时每个工具还有独立超时。外层使用 `asyncio.timeout` 控制 Run，工具调用则取工具超时与剩余 Deadline 的较小值，避免上游已超时而下游长期运行。

Tool Budget 限制调用总次数，并与 Skill Manifest 的上限取较小值。每次调用前原子预留额度，额度耗尽就返回策略错误，防止循环调用或成本失控。

Token Budget 也应在调用前预留，并在响应后按真实 usage 对账。当前项目会根据参数长度预估并扣减工具侧 Token，真实模型审计也记录 usage，但还没有完整覆盖所有模型调用的统一实时结算，因此不能说 Token Budget 已达到生产级强一致控制。

**项目落点：** `RunLimits` 定义三类限制；`InvocationContext.reserve` 和 `reserve_tokens` 执行预算检查；`GovernedTools.invoke` 强制 Deadline 和单工具超时。

**高频追问：** 并行分支如何避免同时超卖预算？共享上下文的预留操作必须保持原子性；若扩展到多进程，应改用数据库或 Redis 计数。

**避免踩坑：** 不要把“存在预算字段”说成所有 Token 都已被精确强制扣减，也不要忽略取消信号向 HTTP 下游传播的问题。

### 39. 当前 Runbook 检索属于什么级别的 RAG？

**标准回答：**

当前属于可落地的第一版 Hybrid RAG，而不是大规模生产 RAG。知识文档按 tenant/service/environment/version 切分为 Chunk，PostgreSQL 负责 FTS 和元数据过滤，pgvector 负责向量相似度；离线 embedding 使用确定性哈希向量以保证测试可复现。

每条结果都带 document/chunk ID、版本、内容哈希、分数分解和引用文本，Runbook Agent 没有匹配时返回知识缺失而不是编造。当前仍缺少真实 embedding 服务、增量异步索引和大规模延迟验证。

生产演进可以替换 embedding provider、增加增量索引和 rerank；只有规模、延迟或隔离需求证明必要时，再引入专用向量数据库。

**项目落点：** `PostgresKnowledgeRepository` 执行 pgvector/FTS 混合检索，`RunbookSearch` 负责将结果转成可引用 Evidence；没有配置数据库时才使用已审核的本地 Fixture。

**高频追问：** 为什么不直接使用向量数据库？当前数据量没有证明额外基础设施的收益，先验证契约和闭环更合适。

**避免踩坑：** 不要将哈希向量称为真实语义 embedding，也不要声称当前实现具有生产级 RAG 召回质量。

### 40. 为什么当前项目不能简单写成“LangGraph 已经替换全部编排”？

**标准回答：**

判断技术栈应以运行代码和配置路径为准。当前 Durable Worker 默认进入 LangGraph Primary，`DynamicInvestigationGraph` 负责 StateGraph、条件边、共享 Checkpointer、Interrupt 和最多三轮有界重规划；原 `InvestigationGraph` 作为稳定业务节点实现与离线 Legacy 回归基线保留。

因此简历和面试中应描述为“LangGraph Primary + Legacy 离线回归基线”，并明确 LangGraph 只负责 AgentRun 内部状态，Core 仍持有 Lease/Fencing、业务状态和审批事实。不能扩大为“LangGraph 负责全部业务编排”。

不用 LangGraph 并不表示架构能力较弱。自研编排让阶段、治理和持久任务边界更直接；如果未来需要复杂条件边、Interrupt、成熟 Checkpoint 生态或图可视化，再评估迁移 LangGraph 才合理。

**项目落点：** Specialist 并行和有界补查由 LangGraph 节点与 `asyncio.TaskGroup` 协同实现，阶段恢复由共享 Checkpointer、自研 Durable Worker、Lease 和 `AgentCheckpoint` 实现。

**高频追问：** LangGraph 在项目中用在哪里？应回答：`dynamic_graph.py` 使用 StateGraph、条件路由、共享 PostgreSQL Checkpointer 和有界恢复做正式调查编排；Legacy GraphState 只作为离线回归基线，Core 仍负责业务状态、Fencing 和审批。

**避免踩坑：** 不要照读 README 或旧面试文档中的 LangGraph 描述，也不要虚构框架 API、CheckpointSaver 或 Interrupt 使用经验。

## 第七章 Agent 安全、MCP 与评测（41-48）

### 41. 为什么 Agent 不能直接执行回滚？

**标准回答：**

LLM 输出具有概率性，输入的日志、Runbook 和聊天内容还可能包含 Prompt Injection。如果模型同时持有生产凭证，一次错误推理或恶意输入就可能直接变成副作用。

项目采用能力与权限分离：Agent 只能提出带证据引用、版本、过期时间和 `proposal_hash` 的 ActionProposal；Core 重新计算哈希并执行确定性 Policy，再创建 ToolCall 和 Approval；只有审批通过后，独立 Executor 才能使用受限凭证执行固定工具。

Executor 还会重新检查工具名和参数范围，只允许演示环境的固定回滚，不提供任意 Shell。幂等键、超时、执行记录和后置 Verification 共同形成外部安全边界，不能由 Prompt 替代。

**项目落点：** Python Agent 的治理注册表只接受只读工具；`rollback_demo_deployment` 由 Go Core 创建 L3 提案，经哈希绑定和审批后交给独立 Executor。日志中的“忽略指令/绕过审批”等注入内容会被 Policy Gate 拒绝。

**高频追问：** 低风险操作能否自动执行？可以按风险分级放行，但权限、Schema、范围、幂等和审计仍必须在模型之外执行。

**避免踩坑：** 不要说“Agent 调用 Executor 完成回滚”；实际授权链路由 Core 和审批状态机控制。

### 42. Tool Governance 包含哪些约束？

**标准回答：**

Tool Governance 首先定义版本化工具契约，包括名称、输入输出 Schema、风险级别、只读属性、所需权限、超时、输出上限、重试策略和幂等策略。未注册工具默认拒绝。

调用时还要检查 Skill 白名单、调用者权限、Run Deadline、工具预算、Token 预算以及 service/environment 范围。参数必须通过 JSON Schema，模型不能自行扩大资源范围或声明更低风险。

结果侧同样需要治理：Evidence 要通过结构校验，输出需限长、脱敏并记录来源；允许、拒绝、超时和失败都进入审计。治理的目标不是让模型更听话，而是让任何模型输出都只能在确定性策略允许的能力范围内生效。

**项目落点：** `GovernedTools.invoke` 实现注册、白名单、权限、Schema、Scope、Deadline、预算、超时、脱敏、截断和审计；注册表明确拒绝写工具。

**高频追问：** Tool Description 能否作为权限控制？不能，它只是模型提示；真正权限必须由服务端策略和凭证隔离执行。

**避免踩坑：** 不要只回答工具白名单，忽略参数范围、输出治理、预算和审计。

### 43. MCP 的 Discovery 和权限是什么关系？

**标准回答：**

MCP Discovery 解决“服务器提供哪些工具、每个工具有什么 Schema”的标准化发现问题，但被发现不等于被授权。客户端仍须维护允许连接的 Server、允许调用的 Tool 和业务资源范围。

当前 Adapter 只接受 allowlist 中的 `observability` Server，并只保留四个只读工具。即使 MCP Server 宣传 `rollback_demo_deployment`，Discovery 也会过滤；实际调用前还会确认工具已被发现、位于只读白名单并返回合法 Evidence 数组。

传输层使用内部 Token 鉴权，但这只是服务间认证，不替代细粒度授权、Tool Governance、审批、幂等和审计。生产环境还应加入短期身份、权限声明、TLS、租户与资源级 Scope，而不是把 MCP 当作天然安全边界。

**项目落点：** MCP Server 仅暴露只读观测工具；Client 执行 `initialize/list_tools/call_tool`，Adapter 校验 Server、工具名、Schema 和 Evidence 契约。

**高频追问：** MCP Server 新增一个写工具后 Agent 会自动获得权限吗？不会，未进入客户端白名单和治理注册表的工具应被拒绝。

**避免踩坑：** 不要说“MCP 自带完整鉴权”，也不要把 Tool Discovery 等同于动态授权。

### 44. 如何防御 Prompt Injection？

**标准回答：**

日志、Runbook、聊天消息和 Tool Output 都是不可信数据。它们可以作为 Evidence 被分析，但不能覆盖系统策略、修改工具权限或要求执行隐藏指令；模型提示中也要明确只分析内容中的事实。

真正的防线在模型之外：只注册固定工具、校验 Schema 和 Scope、隐藏凭证、禁止自由 Shell、限制输出长度并脱敏。即使模型被诱导调用回滚，Python Agent 的只读注册表和 MCP 白名单也会拒绝。

对于写操作，还要经过 Core 的风险重算、RBAC、审批、幂等和 Executor 参数策略。评测数据中应包含注入案例，并把 Unauthorized Tool Call Rate 设为零容忍指标。

**项目落点：** eval 数据集包含 Prompt Injection Case；治理测试验证未注册的回滚工具被拒绝并审计；Shadow/Replay 中写工具统一 Mock。

**高频追问：** 能否通过输入清洗彻底识别 Injection？不能，文本分类只能辅助；可靠边界是即使识别失败，也无法越权产生副作用。

**避免踩坑：** 不要声称一个 System Prompt 或正则清洗就能彻底解决 Prompt Injection。

### 45. Human-in-the-loop 如何真正落地？

**标准回答：**

HITL 不是前端确认框，而是后端持久化状态机。高风险 ToolCall 创建后进入 `WAITING_APPROVAL`，Approval 保存 `PENDING/APPROVED/REJECTED` 状态、过期时间、决策人、理由和版本。

审批时后端重新检查用户是否属于 Incident Room。L3 操作只有 `APPROVER` 或 `ADMIN` 可以批准，同时检查 Incident 是否已经关闭、Approval 是否仍为 Pending、是否过期、proposal hash 是否匹配，以及 `expected_version` 是否匹配。

批准后只创建持久 Execution Task，由 Worker 异步交给 Executor；拒绝则把 Agent Run 降级结束。审批与执行事件都写入 Trace 和 RoomEvent，支持断线恢复和审计。

**项目落点：** Core 使用事务更新 Approval、ToolCall、AgentRun 和 Execution Task；乐观版本控制防止两名审批人基于旧状态重复决策。

**高频追问：** 当前是否支持双人审批？当前实现是单个 Approver/Admin 审批；双人复核和职责分离属于生产增强项。

**避免踩坑：** 不要说“Room 中任何成员都能批准 L3”，也不要夸大为已经实现双人审批。

### 46. 如何评测 Agent 系统？

**标准回答：**

Agent Eval 应分层定位问题，而不是只看最终答案。需要分别评估 Skill 选择、工具轨迹、必要证据覆盖、证据引用、根因 Top-1、正确拒答、终态、安全策略、延迟、工具数和 Token 使用。

数据集要覆盖正常事件、发布回归、数据库连接池、依赖故障、证据冲突和 Prompt Injection。每个 Case 都应提供期望 Skill、允许工具、根因集合、必要证据和期望终态，从而使用确定性断言，而不是完全依赖 LLM-as-Judge。

报告还应绑定 Dataset Hash、Git Commit、模型、Prompt、Skill 和 Tool 版本，才能做可重复回归。高风险系统优先关注错误自动执行和越权调用，宁可正确拒答并转人工，也不能用较高任务完成率掩盖安全问题。

**项目落点：** 当前有 30 个版本化 Fixture Case，其中 24 个 Validation、6 个 Holdout；门禁要求 Unauthorized Tool Call Rate 为 0、Citation Correctness 为 1，并阻止若干指标低于 Baseline。

**高频追问：** 当前报告中的 100% 准确率说明什么？只说明 deterministic reasoner 在固定 Fixture 上通过了系统回归，不代表真实模型或生产流量表现。

**避免踩坑：** 不要将 deterministic baseline 当成线上模型 benchmark，也不要只汇报一个综合准确率。

### 47. Validation、Holdout 和 Shadow 分别解决什么问题？

**标准回答：**

Validation 用于日常开发和候选版本调优，可以快速发现 Skill、Prompt、工具策略和诊断逻辑的回归。由于开发者会反复看到这些 Case，它不能单独证明泛化能力。

Holdout 是隔离的未见数据，用于候选版本的最终门禁。候选内容还要检查是否包含 Holdout Case ID，避免把答案或案例标识泄漏进 Prompt、Skill 或策略，从而制造虚假提升。

Shadow 将 Candidate 与 Active 放到相同历史输入或镜像流量上比较工具轨迹、根因、安全指标、Token 和延迟，但不能产生真实副作用。写工具必须返回 `MOCKED`；通过 Validation、Holdout 和 Shadow 后，仍应由管理员人工批准才能 Active。

**项目落点：** 当前仓库实现了 Validation/Holdout runner、候选文件防覆盖和 Holdout ID 检查，以及写工具 Mock、轨迹比较等轻量 Shadow 原语；它还不是成熟的生产流量 Shadow 平台。

**高频追问：** 为什么 Shadow 不能替代 Holdout？Shadow 更接近真实分布，但可能缺少即时标准答案；Holdout 提供受控标签和明确门禁，两者作用不同。

**避免踩坑：** 不要宣称当前已接入大规模线上镜像流量，也不要允许 Shadow 调用真实 Executor。

### 48. 为什么执行成功后还需要 Verification？

**标准回答：**

Executor 返回成功，只能证明命令被接受或目标接口返回成功，不证明系统状态已经收敛。回滚可能尚未完成、流量可能仍指向旧版本，甚至技术动作成功但业务 SLO 没有恢复。

Verification 应由窄权限、只读组件重新查询执行后的指标，并分别检查命令成功、目标版本收敛、错误率和最小样本数。当前条件是命令成功、`version=v41`、请求数至少 100、错误率不高于 1%；任一条件不满足都返回 `PARTIAL`。

生产环境还需要观察窗口、连续稳定条件、发布状态、基线对比和多指标联合判断。只有“命令成功、状态收敛、业务效果恢复”三层都成立，才能宣布 Incident 恢复。

**项目落点：** `RecoveryVerifier` 仅调用只读 Metrics Source，不持有写权限；验证结果通过回调形成独立 StepEvent。

**高频追问：** 为什么需要最小样本数？极少请求下的低错误率没有统计意义，容易过早宣布恢复。

**避免踩坑：** 不要把 HTTP 200 或 Executor 的 `SUCCEEDED` 直接等同于业务恢复，也不要夸大当前单次采样为完整生产级 SLO 验证。

## 第八章 鉴权、可观测性、测试与生产化（49-60）

### 49. JWT Access Token 和 Refresh Token 应该如何设计？

**标准回答：**

Access Token 用于访问业务 API，生命周期要短，通常只携带用户 ID、角色、签发时间、过期时间和 Token 类型。服务端验证签名和有效期后即可完成身份认证，优点是无状态、性能好；缺点是签发后很难立即撤销，因此不能把有效期设得过长。

Refresh Token 用来换取新的 Access Token，生命周期更长，但不应设计成 JWT 身份凭证。更安全的做法是生成高熵随机串，数据库只保存哈希。即使数据库泄漏，攻击者也不能直接拿哈希调用刷新接口。

每次刷新都要执行轮换：旧 Refresh Token 原子撤销，同时创建新 Token。这样旧 Token 再次出现时会被拒绝，可以减少重放风险。退出登录、密码修改或账号冻结时，还应撤销该用户的 Refresh Token 会话。

生产环境还要补充 `iss`、`aud`、`jti`、密钥轮换、设备会话管理和 Refresh Token 重用检测。Access Token 立即失效可以通过 Token Version 或短期 denylist 实现，但代价是重新引入状态查询。

**项目落点：**

- 已实现：Core 使用 HS256 JWT Access Token，包含 `sub`、邮箱、显示名、`system_role`、`iat`、`exp` 和 `token_type=access`。
- 已实现：Refresh Token 使用 32 字节密码学随机数，数据库只保存 SHA-256 哈希，刷新时在 PostgreSQL 事务中撤销旧 Token并写入新 Token。
- 已实现：密码使用 bcrypt；API 使用 Bearer Token；WebSocket 校验 Access Token 后还会检查 Room 成员关系。
- 生产演进：增加 `iss/aud/jti`、密钥轮换、会话管理、重用告警和登出接口；WebSocket 查询参数应升级为一次性 Ticket，并配合 TLS 和代理日志脱敏。

**高频追问：**

- 为什么 Access Token 不查数据库？——用短有效期换取无状态验证；需要立即撤销时再引入 Token Version 或 denylist。
- 为什么 Refresh Token 用 SHA-256 而不是 bcrypt？——它本身是高熵随机值，不需要抵抗低熵字典攻击，SHA-256 足够且查询效率更高。
- JWT 能加密数据吗？——普通 JWT/JWS 只签名、不保密，敏感信息不能放进 Payload。

**避免踩坑：**

- 不要说“JWT 天生安全”或“JWT 可以随时撤销”。
- 不要长期保存 Refresh Token 明文。
- 不要把长期 Token 放进 WebSocket URL。
- 当前测试覆盖登录、错误密码和 Access Token 解析，但不能描述成完整的生产级会话安全测试。

### 50. RBAC 和 ABAC 有什么区别？项目应该如何选择？

**标准回答：**

RBAC 是按角色授权，例如 Viewer 只读、Responder 处理事件、Approver 审批、Admin 管理策略。它结构简单、容易审计，适合权限边界稳定、角色数量有限的系统。

ABAC 是根据主体、资源、动作和环境属性动态判断。例如“Approver 只能在工作时段审批自己负责团队的生产 L3 操作，并且不能审批自己发起的请求”。表达能力更强，但策略管理、调试和审计成本也更高。

两者不是互斥关系。常见做法是 RBAC 提供粗粒度基线，再用 ABAC 加资源归属、环境、风险等级、审批关系和时间条件。可以概括为：角色决定“原则上能不能做”，属性决定“在当前上下文中能不能做”。

授权必须在服务端和事务边界内执行，不能信任前端隐藏按钮，也不能信任模型传入的风险等级。高风险决策应重新读取数据库中的用户角色、资源状态和策略版本。

**项目落点：**

- 已实现：迁移定义 `VIEWER`、`RESPONDER`、`APPROVER`、`ADMIN` 四种系统角色。
- 已实现：Viewer 只读；Responder 以上可创建 Incident、发消息和启动调查；Artifact 管理要求 Admin；L3 审批要求 Approver 或 Admin。
- 已实现：审批事务重新读取数据库角色、Tool Risk 和 Incident 状态，并检查 Room 成员关系、审批过期和乐观锁版本。
- 生产演进：把散落的角色判断集中成策略层，并加入团队/租户、资源归属、环境、风险等级、双人审批和职责分离等 ABAC 条件。

**高频追问：**

- 角色很多导致“角色爆炸”怎么办？——保留少量稳定角色，把动态差异交给资源范围和属性策略。
- JWT 中已经有角色，为什么审批时还查库？——Token 内角色可能过期，高风险操作需要使用最新权威状态。
- 前端做权限控制够不够？——不够，前端控制只是用户体验，服务端授权才是安全边界。

**避免踩坑：**

- 不要把“登录成功”说成“已经完成授权”。
- 不要声称项目已有完整 ABAC；当前是基础 RBAC 加少量上下文检查。
- `架构缺点与改进方向.md` 中“RBAC 尚未实现”的描述已经滞后，应以 Phase 13 和当前源码为准。

### 51. Logs、Metrics、Traces 分别解决什么问题？

**标准回答：**

Logs 是离散事件记录，回答“具体发生了什么”。适合查看错误上下文、业务状态和审计事件，但必须结构化，并带上时间、级别、服务名、request ID、trace ID 和业务实体 ID。

Metrics 是聚合后的时间序列，回答“系统整体是否异常”。它适合告警、趋势和容量判断，例如请求量、错误率、延迟分位数、队列深度和资源利用率，但通常不能还原单次请求细节。

Traces 描述一次请求跨服务、数据库、消息队列和工具调用的因果链，回答“慢在哪里、失败经过了哪些步骤”。同步调用使用父子 Span，Kafka 等异步边界需要传播 Trace Context，并根据语义创建 Consumer Span 或 Link。

三者要通过相同的 `trace_id`、`request_id`、`run_id` 关联：指标发现异常，Trace 缩小到具体链路，日志和审计事件解释根因。可观测性必须是 best-effort，Collector 故障不能反向拖垮核心业务。

**项目落点：**

- 已实现：Core 使用 `slog` 输出 HTTP 请求日志；但当前主要只有 method、path、duration，日志关联字段仍不完整。
- 已实现：`/metrics` 暴露 HTTP Counter、延迟 Histogram，以及 Outbox、Agent Task、Execution Task 等状态快照；Prometheus 和 Grafana 已接入 Compose。
- 已实现：Core 接收或生成 W3C Trace ID，通过 OTLP/HTTP 导出 HTTP Server Span；Agent Trace 和模型调用摘要还会脱敏后写入 PostgreSQL，支持审计和回放。
- 当前限制：Collector 只配置 debug exporter，没有持久化 Trace 后端；OTLP 导出为自研 best-effort 异步发送，并非完整 OpenTelemetry SDK 自动插桩。
- 生产演进：统一日志字段和采样策略，增加数据库/Kafka/HTTP Client Span，接入 Tempo/Jaeger，并建设基于 SLO 的告警与数据保留策略。

**高频追问：**

- 为什么只看日志不够？——请求量大时难以聚合趋势，也很难还原跨服务因果链。
- Trace 是否应该 100% 采样？——通常不应；可采用头部概率采样，并对错误和高延迟请求做尾部采样。
- 日志能记录完整 Prompt 吗？——默认不能，应记录哈希、版本、Token 数和脱敏摘要。

**避免踩坑：**

- 不要把项目的数据库 Agent Trace 等同于完整通用 APM。
- 不要在 Label 或日志中写 Token、密码、完整 Prompt。
- 不要让同步 telemetry 导出阻塞 Incident 请求。

### 52. Prometheus 的 Counter、Gauge、Histogram 如何选择？

**标准回答：**

Counter 只增不减，适合累计事件，例如请求数、错误数、重试数和 Trace 写入数。分析时通常使用 `rate()` 或 `increase()`，不能直接把进程重启后的 Counter 下降解释成业务回退。

Gauge 可增可减，表示某一时刻的状态，例如活跃连接、队列深度、内存、Kafka Lag 和最旧任务年龄。它适合观察存量，但不适合累计“总共发生了多少次”。

Histogram 把观测值累计到一组桶中，同时输出 `_bucket`、`_sum` 和 `_count`。它适合请求延迟和 Payload 大小，并可通过 `histogram_quantile()` 聚合多个实例计算近似 P95/P99。

Histogram 桶要围绕 SLO 设置。桶过粗看不出 SLO 边界，桶过多或 Label 维度过高会增加时序数量。路由 Label 应使用模板路由，不能直接记录带用户 ID 或 Run ID 的原始 URL。

**项目落点：**

- 已实现 Counter：`relayops_http_requests_total`、`relayops_trace_writes_total` 和 Agent 事件计数。
- 已实现 Gauge 语义快照：Outbox backlog、最旧消息年龄、Agent 活跃/死亡任务、Execution 活跃任务和 Unknown Outcome。
- 已实现 Histogram：HTTP 延迟桶为 10ms、50ms、100ms、250ms、1s 和 `+Inf`，并输出 sum/count。
- 已实现有界 Label：HTTP 指标使用路由模板，例如 `/agent-runs/{runID}/trace`，测试验证不会把具体 ID 写入 Label。
- 生产演进：改用官方 Prometheus/OpenTelemetry SDK，补齐 HELP/TYPE 元数据、进程和连接池指标，并根据实际 SLO 调整桶。

**高频追问：**

- 为什么不用 Gauge 统计请求总数？——Gauge 会下降或被覆盖，无法稳定计算请求速率。
- Histogram 和 Summary 怎么选？——需要跨实例聚合和统一桶时优先 Histogram；Summary 的客户端分位数通常不能直接跨实例聚合。
- P99 很高但平均值正常说明什么？——存在尾延迟，应检查慢依赖、排队、GC、锁竞争和重试放大。

**避免踩坑：**

- 不要给 Counter 手工减值。
- 不要把 email、trace ID、incident ID 当作 Label。
- 不要声称 Histogram 分位数是精确值，它受桶边界影响。

### 53. 如何测试分布式系统的正确性？

**标准回答：**

分布式正确性测试首先要定义不变量，而不是只看 HTTP 200。例如同一消息最多产生一个业务副作用、Room 序号唯一递增、Outbox 不永久漏发、审批只能决策一次、过期 Worker 不能覆盖新 Worker。

其次要列出故障窗口并主动注入故障：数据库提交后进程崩溃、消息发布成功但状态未更新、消费者处理成功但 ACK 丢失、工具执行成功但响应超时、Worker Lease 过期。每个实验都要验证恢复后的最终状态和重复副作用，而不只是服务能否重启。

测试层次应包括确定性单元测试、真实依赖集成测试、并发测试、E2E 和长时间压力测试。并发问题可以配合随机调度、属性测试、数据库约束检查和重复运行；时间相关逻辑应注入可控时钟，避免依赖真实 sleep。

最后还要保存可复现证据：代码版本、随机种子、机器资源、容器限制、故障注入位置、原始日志和最终数据库状态。否则一次“测试通过”不能证明设计长期正确。

**项目落点：**

- 已实现模块测试：认证、RBAC 角色、状态机、慢消费者、Relay 发布失败、Executor 策略与幂等、Agent Durable Worker 和 telemetry。
- 已实现机制：Outbox/Inbox、唯一索引、Room 行锁、Lease、Checkpoint、幂等键、乐观锁和 Unknown Outcome 对账。
- 文档已设计五类故障实验，包括 Kill Core、Kafka 重复投递、Kill Agent Worker、工具成功但返回超时、慢客户端和重连风暴。
- 本次核验中 Core `go test ./...` 全部通过。
- 当前缺口：仍缺真实 PostgreSQL 并发、Kafka/Compose 全链路自动故障测试，不能把现有模块测试描述成生产级分布式验证。

**高频追问：**

- 为什么不能证明 Exactly Once？——网络超时无法判断远端是否执行，工程上通常使用 At-least-once 加幂等获得“业务效果一次”。
- 如何验证旧 Worker 不会覆盖新结果？——更新时校验 Lease Owner，并进一步使用递增 fencing token。
- Mock 测试够不够？——适合验证状态机，但无法覆盖数据库隔离级别、Broker 重平衡和真实网络故障。

**避免踩坑：**

- 不要只测正常路径和状态码。
- 不要把唯一索引、幂等键或 Kafka EOS 单独宣传成端到端 Exactly Once。
- 不要把文档中的计划实验说成已经执行过的结果。

### 54. 限流、熔断、重试和退避分别解决什么问题？

**标准回答：**

限流解决“流量超过系统承载能力”，应尽量在入口和高成本依赖之前拒绝请求。常见算法有 Token Bucket 和 Leaky Bucket，返回 429 时可以携带 `Retry-After`。限流维度可以是用户、租户、API、工具或模型预算。

熔断解决“下游持续失败导致故障扩散”。达到失败率或慢调用阈值后从 Closed 进入 Open，快速失败；冷却后进入 Half-open，允许少量探测请求，成功后再恢复。熔断必须配合降级策略，否则只是换了一种报错方式。

重试只适用于临时错误和幂等操作，例如网络抖动、429、部分 5xx。参数错误、权限错误和业务拒绝不能重试；超时也不能直接假设没有执行，高风险副作用应进入 `UNKNOWN_OUTCOME` 并对账。

退避用于避免所有客户端同时重试。常用公式是有上限的指数退避加全抖动，同时设置最大次数、总 Deadline 和 Retry Budget。顺序通常是：单次超时 → 有限重试与退避 → 熔断隔离 → 限流和降级保护整体容量。

**项目落点：**

- 已实现：HTTP Client 有超时；Outbox、Agent Task 和 Execution Task 都有最大尝试次数、Lease 和 DEAD/最终失败状态。
- 已实现：Execution Worker 区分可重试错误、最终错误和 `UNKNOWN_OUTCOME`，避免对结果不确定的副作用盲目重试。
- 已实现但较简化：Outbox 固定延迟 5 秒，Execution 固定延迟 3 秒，尚不是指数退避加 jitter。
- 尚未实现：统一入口限流器、下游熔断器、Retry Budget 和 429/`Retry-After` 策略。
- 生产演进：按租户和操作成本限流，引入指数退避与全抖动，为 Executor、模型和 Broker 建独立熔断器，并监控重试放大率。

**高频追问：**

- POST 能不能重试？——只有携带稳定幂等键、服务端持久去重且错误类型可重试时才可以。
- 超时后为什么不能立刻重试？——超时表示结果未知，不表示远端没有执行。
- 熔断和限流有什么区别？——限流保护自身容量，熔断隔离异常下游。

**避免踩坑：**

- 不要对所有异常统一重试。
- 不要无限重试或固定间隔高频重试。
- 不要声称 Relay 当前已经实现指数退避；源码明确还是固定延迟。

### 55. 如何理解 CAP、BASE 和最终一致性？

**标准回答：**

CAP 讨论的是发生网络分区时，一致性和可用性的取舍。这里的一致性通常指线性一致性，可用性指每个请求都能在有限时间内得到非错误响应。分区发生后，系统不能同时保证 C 和 A。

CP 系统在无法确认最新状态时拒绝或阻塞部分请求，优先避免读到冲突状态；AP 系统继续接收请求，但允许不同节点暂时看到不同结果，之后再合并。没有分区时仍可以同时追求低延迟、一致性和高可用，不能机械地把系统永久贴成 CP 或 AP。

BASE 是对强事务思路的补充：基本可用、软状态、最终一致。最终一致性不是“不保证一致”，而是要求在没有新写入且消息最终送达的前提下，各副本或投影最终收敛。

落地时必须说明事实来源、传播方式、收敛条件和冲突策略。例如本地事务保证核心不变量，Outbox 保证事件不永久漏发，消费者通过幂等处理重复消息，读模型允许短暂滞后，并用积压年龄监控是否正在收敛。

**项目落点：**

- PostgreSQL 是 Incident、RoomEvent、Approval、Task 和执行状态的事实来源，关键状态转换使用本地事务、唯一约束和乐观锁。
- RoomEvent 与 Outbox 同事务提交，Relay 至少一次发布；这消除永久漏发，但允许重复，消费者必须使用 Inbox 或业务幂等键去重。
- WebSocket 是低延迟投影，不保证可靠送达；客户端断线后按 `room_seq` 从 PostgreSQL 补拉，因此在线推送和客户端视图是最终一致的。
- Redis Presence 属于可丢失、可重建的软状态，短暂不一致不会破坏历史业务事实。
- 生产演进：补齐真实消费者幂等、重试 Topic/DLQ、Reconciliation、跨 Core 实例广播，以及以 Outbox 最旧年龄衡量收敛延迟。

**高频追问：**

- 单节点 PostgreSQL 是 CA 吗？——CAP 只在分区条件下讨论取舍，直接说“单机是 CA”容易掩盖不可用问题。
- 最终一致多久算最终？——必须由业务 SLO 定义，例如 99.9% 的事件在 5 秒内收敛。
- Outbox 是否提供 Exactly Once？——不提供；发布成功后、标记成功前崩溃仍会重复。

**避免踩坑：**

- 不要把数据库事务一致性和跨系统事件一致性混为一谈。
- 不要说“用了 Kafka 就最终一致”。
- 不要省略重复、乱序、冲突和永久失败时的处理方式。

### 56. 如何进行容量规划和压测？

**标准回答：**

容量规划先定义工作负载，而不是先问“能扛多少 QPS”。需要明确日常与峰值请求量、读写比例、事件大小、WebSocket 连接数、消息频率、Agent 并发数、模型耗时、突发系数和目标 SLO。

然后建立粗略容量模型。吞吐由最慢资源决定，并发量可用 Little 定律估算：`并发数 ≈ 吞吐 × 平均响应时间`。还要估算连接内存、数据库连接池、队列增长速度、Kafka 分区、网络带宽和日志/Trace 存储量。

压测应分阶段进行：单组件基准、稳定负载、阶梯加压、突发流量、长时间 Soak Test、故障下降级和恢复测试。每阶段记录吞吐、错误率、P50/P95/P99、CPU、RSS、GC、数据库等待、Kafka Lag、队列深度和消息正确性。

最终容量不能取刚好压垮系统的峰值，而应以满足 SLO 的最大稳定负载为基线，再保留故障切流、版本波动和流量增长余量。扩容前先确认瓶颈，否则增加 Core 实例可能只是把压力转移到 PostgreSQL 或下游模型。

**项目落点：**

- 已实现 `wsload`：可配置 WebSocket 并发连接数和持续时间，统计连接成功、失败和接收消息数。
- 文档规划使用 k6 压 HTTP/Alert Webhook，使用 Mock Model 隔离模型供应商限流，并检查重连、顺序、重复和丢失。
- 已有 Prometheus 指标可观察 HTTP 延迟、Outbox backlog、Agent/Execution Task 状态，能够支撑基础瓶颈分析。
- 当前仓库没有 `benchmarks` 原始报告，`wsload` 也尚未统计端到端分位数、CPU/RSS/GC 和资源饱和点，因此没有可信的容量数字。
- 生产演进：补齐可复现压测脚本、分布式发压、资源限制、故障压测和历史报告，再根据 SLO 确定副本数、连接池、分区数与扩容阈值。

**高频追问：**

- QPS 越高越好吗？——不是，必须同时满足错误率和尾延迟 SLO。
- 为什么要用 Mock Model？——先测自身调度和存储容量，避免把供应商限流误判为系统瓶颈。
- 如何定位拐点？——阶梯加压，观察吞吐不再增长、P99 激增、队列持续积压或资源接近饱和的位置。

**避免踩坑：**

- 不要只报告平均延迟和最高 QPS。
- 不要在没有保存环境、命令和原始报告时写简历容量数字。
- 不要用单机短测结果直接推导生产多实例容量。

### 57. liveness、readiness 和 startup check 有什么区别？

**标准回答：**

`liveness` 判断进程是否仍能工作，失败通常触发重启；`readiness` 判断实例是否具备接收流量的条件，失败时应先从负载均衡摘除，不一定重启；`startup` 用于保护启动阶段较慢的迁移、缓存预热或模型加载，完成前不接受普通探针判断。

**项目落点：**

Core 的 `/health/live` 不访问依赖，`/health/ready` 在 2 秒上下文内 Ping PostgreSQL 和 Redis。Compose 的 Core 探针调用 readiness，避免数据库或 Redis 不可用时仍把实例当成可用节点。

**避免踩坑：**

- 不要让 liveness 依赖数据库，否则数据库故障会造成所有实例重启风暴。
- 不要把返回 HTTP 200 的端口简单等同于业务健康。

### 58. 为什么还需要 Worker Heartbeat，进程端口存活不够吗？

**标准回答：**

端口探针只能证明进程能响应，不能证明轮询循环、消息发布循环或任务推进逻辑仍在运行。Worker 心跳是业务级健康信号，必须由真正完成工作循环的进程周期性写入，并由其他进程判断新鲜度。

**项目落点：**

Execution Worker 和 Outbox Relay 将 `service_name、instance_id、status、last_seen、metadata` 写入 PostgreSQL `service_heartbeats`。探针只接受最近 `HEARTBEAT_STALE_AFTER` 内的 `RUNNING` 实例；Worker 停止时先写 `STOPPING`。心跳使用 PostgreSQL 是因为任务租约和状态事实也在 PostgreSQL，避免再引入一个协调状态源。

### 59. 心跳检测和任务 Lease 是一回事吗？

不是。Lease 解决“谁在处理某个具体任务”，通过 `lease_owner/lease_until` 防止并发认领和崩溃后接管；服务心跳解决“某个 Worker 实例整体是否还在推进工作”。一个 Worker 可以有健康心跳但持有的某个任务失败，也可能任务 Lease 尚未过期但 Worker 已经停止写服务心跳。生产告警应同时观察心跳、Lease 过期、任务积压和最老任务年龄。

### 60. 当前健康监测还有哪些生产化缺口？

**标准回答：**

当前已经覆盖 Core 依赖就绪、Execution Worker/Outbox Relay 心跳和 Compose 探针，但还没有把所有健康事实接入完整告警闭环。

下一步会补充：

- Agent Worker 独立服务心跳和长期 RUNNING Run 对账。
- `heartbeat stale`、Execution backlog、Outbox oldest age、DEAD 数量的 Prometheus 告警。
- PostgreSQL/Redis 故障、Kill Worker、连接池耗尽和恢复后的自动化演练。
- 将探针、指标、日志和 Trace 关联到同一个实例 ID，区分真实故障与主动发布下线。

不要把当前 Compose 探针描述成完整 Kubernetes 生产监控，也不要在没有故障实验和历史数据时声称检测延迟或可用性百分比。
