# ADR-007：Agent 架构升级基线与契约冻结

## 状态

已接受，适用于 Agent 架构升级阶段 0；阶段 1 的在线运行决策由 ADR-008 补充。

## 背景

RelayOps 当前同时存在两种 Agent 编排实现：

1. `InvestigationGraph`：基于自研 `GraphState + asyncio` 的四阶段调查图，是当前稳定业务路径；
2. `DynamicInvestigationGraph`：基于 LangGraph `StateGraph` 的动态调查图，支持 Checkpoint、有限重规划和 Interrupt；阶段 0 时通过 `AGENT_DYNAMIC_GRAPH_MODE=shadow` 做候选验证。

如果在没有冻结输入、输出和恢复边界的情况下直接切换，会无法判断回归来自模型、工具、证据聚合还是编排器。

## 决策

### 1. 升级顺序

阶段 0 只冻结事实、契约和评测基线；阶段 1 由 ADR-008 将 LangGraph 提升为 Primary；阶段 3 才拆分 Supervisor 和 Specialist 子图；阶段 5 才引入 Hybrid RAG。

### 2. 业务事实来源

Core/PostgreSQL 继续负责：

- Incident、AgentRun、AgentTask 生命周期；
- Worker Claim、Lease、Heartbeat、Fencing 和取消；
- Approval、Execution、Verification；
- 业务阶段、Step、Trace 和最终状态。

LangGraph Checkpointer 只负责：

- 一次 AgentRun 内的节点状态；
- 条件分支和有界循环位置；
- Specialist 子图的内部恢复状态；
- Interrupt 所需的图控制状态。

LangGraph 不直接更新 Incident、Approval 和 Execution 业务表。

### 3. 阶段 0 契约

新增以下向后兼容的 Pydantic 契约：

- `SupervisorPlan`：调查假设、专家选择、必要证据和预算；
- `SpecialistRequest`：专家子图输入和权限/预算边界；
- `SpecialistResult`：专家结构化输出和 Evidence 引用；
- `InvestigationControlState`：图控制状态，不保存大段原始日志；
- `ActionProposal`：高风险动作提案，阶段 0 只冻结字段。

这些契约在阶段 0 不替换 `StageState` 和现有 API，后续阶段通过适配器逐步接入。

### 4. 评测基线

基线必须记录：

- Git Commit；
- 工作区状态和指纹；
- Validation/Holdout Dataset SHA-256；
- Reasoner、Prompt、Skill 和 Tool 版本；
- 根因、证据引用、冲突、延迟和工具调用指标。

Validation 可以保留逐 Case 详情用于调试；Holdout 报告不得保存标准答案、预测根因和 Citation ID。

## 影响

- 后续阶段必须保持阶段 0 契约兼容，或者提供明确版本迁移；
- 评测数据集的标准答案不能为适应新实现而修改；
- 当前工作区已有的无关未提交修改不属于阶段 0，不能被自动暂存；
- 当前基线可能显示 `git_worktree_dirty=true`，提交阶段 0 后应重新生成干净基线；
- 阶段 0 不声称 LangGraph 已经成为正式主路径，也不声称任何生产性能收益。

## 不采用的方案

- 不在阶段 0 引入新的 Agent 框架；
- 不同时维护第三套 Temporal Workflow；
- 不把所有 Graph State 复制进 Core 业务表；
- 不用 LLM 输出替代契约、权限和证据校验。
