# ADR-008：LangGraph 作为正式调查编排器

- 状态：Accepted（阶段 1）
- 日期：2026-08-17

## 背景

阶段 4 的 LangGraph 只在线 Shadow，Legacy 图负责正式诊断。长期保留两条在线路径
会造成重复工具调用、重复 StepEvent、额外延迟以及“哪套结果是真实结果”的歧义。

## 决策

将 `DynamicInvestigationGraph` 提升为 Durable Worker 的 Primary 编排器，配置统一为
`AGENT_GRAPH_MODE=legacy|langgraph`。Legacy 只作为显式回退和离线 replay 基线。

LangGraph 的职责是节点编排、有限重规划和内部恢复；Core 继续拥有 AgentTask、Lease、
Fencing、StepEvent、RemediationProposal、Verification 和业务 Checkpoint。一次调查的
`thread_id` 固定映射为 `agent_run_id`，Core Checkpoint 只保存 LangGraph checkpoint 引用
和业务阶段摘要，不复制整张图的 Channel。

高风险动作采用 `approval_mode=core`：图生成结构化动作建议，Core 从 Diagnosis StepEvent
创建审批提案。这样保留现有审批事实源，避免 LangGraph Interrupt 与 Core Proposal 双写。

## 备选方案

1. **继续在线 Shadow**：风险最低，但长期重复调用和结果歧义，不符合正式迁移目标。
2. **直接删除 Legacy**：迁移回滚和离线质量比较困难，无法定位行为差异。
3. **让 LangGraph 直接写 Core/执行回滚**：破坏事实源边界和审批安全模型，拒绝采用。

## 后果

- 正向：动态图、Checkpoint、重规划成为真实运行路径；旧 API、StepEvent 和 Core 审批不变。
- 代价：共享 PostgreSQL Checkpointer 需要独立连接池和 schema 迁移；SQLite 只保留为显式测试模式。
- 回滚：设置 `AGENT_GRAPH_MODE=legacy`，不需要改数据库 Schema；不兼容的 LangGraph
  Checkpoint 会显式报错，不会被旧图误读。
