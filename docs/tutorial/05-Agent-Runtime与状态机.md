# 05 Agent Runtime 与状态机

## 1. Agent 不是一次 HTTP 调用

故障调查可能持续数分钟到数小时，中间需要重试、等待审批、执行工具和验证。因此 Agent 必须是可持久化、可暂停、可恢复的运行时。

## 2. 状态机

```text
PENDING
-> COLLECTING_CONTEXT
-> RETRIEVING
-> PLANNING
-> EXECUTING_READ_TOOLS
-> ANALYZING
-> WAITING_APPROVAL
-> EXECUTING_WRITE_TOOL
-> VERIFYING
-> SUCCEEDED / FAILED / CANCELLED / TIMED_OUT / WAITING_HUMAN
```

状态转移需要检查当前状态、Run Version 和 Deadline。“审批成功”不能直接将已取消或已超时的 Run 恢复为执行中。

## 3. 层级式多 Agent Graph

Phase 3 使用一个 Coordinator 和四个受控 Specialist Subgraph，而不是单 Agent 顺序调用所有工具，也不是多个 Agent 自由聊天：

```text
Coordinator
├─ Metrics Agent  ─┐
├─ Logs Agent     ─┼─> Evidence Aggregator -> Coordinator -> Diagnosis
├─ Deploy Agent   ─┤
└─ Runbook Agent  ─┘
```

Coordinator 负责计划、选择分支、分配预算、传播 Deadline、判断停止条件和生成最终诊断。Specialist 只看到完成自身任务所需的上下文，并只能调用自己的最小工具集：

- Metrics Agent：错误率、延迟、流量和时间窗口对比。
- Logs Agent：错误聚类、关键日志、堆栈和正常/异常版本对比。
- Deploy Agent：发布、配置和版本变更与异常时间关联。
- Runbook Agent：Runbook/历史 Incident 混合检索并返回引用。

每个 Specialist 返回统一的结构化 `InvestigationResult`：`finding`、`evidence_refs`、`counter_evidence_refs`、`confidence`、`remaining_questions`、`status`。Evidence Aggregator 只负责确定性的校验、去重和来源绑定，不使用 LLM 篡改原始证据。

### 多 Agent 运行约束

- 并行分支共享只读 `IncidentContext`，不直接修改彼此状态。
- 每个 Agent 有独立 Deadline、最大步骤、工具次数、Token 预算和重试次数。
- 单个分支失败以 `PARTIAL/FAILED/TIMED_OUT` 返回，Coordinator 决定降级诊断还是停止。
- Agent 通过结构化结果协作，不通过无限对话协商。
- 每个 Agent 的 Prompt、工具轨迹和结果都能独立回放和评测。

## 4. Graph 公共节点

### Collect

构建稳定的 `RunContext`：Incident、服务、环境、最近消息、已有证据、权限、预算和 Deadline。

### Retrieve

检索 Runbook 与历史 Incident，只返回带来源和权限范围的 Context Item。

### Plan

模型使用 Structured Output 输出：假设、需要的证据、拟调用工具、风险和停止条件。

### Execute Read Tools

只执行无副作用工具。工具结果先结构化、限长和脱敏，再返给模型。

### Analyze

对每个假设保存支持证据、反证、待验证点和排序分数。分数只是决策辅助，不包装为真实统计概率。

### Approval / Execute / Verify

高风险写操作暂停等待审批；执行后重新查询指标。“API 返回成功”不等于“故障恢复”。

## 5. 业务状态与 LangGraph Checkpoint

LangGraph Checkpoint 保存图内部运行状态；自建 `agent_runs/agent_steps` 保存业务状态和审计数据。两者分工：

- 框架替换时，业务 API 和历史记录不丢失。
- Checkpoint 可重放图节点；业务表提供严格的幂等与权限。
- 如果节点恢复时从头执行，节点前的副作用必须幂等。

## 6. Deadline、取消与预算

Run 包含：

```text
deadline_at
max_steps
max_tool_calls
token_budget
max_reflections
```

子操作超时应取 `min(自身上限, 父任务剩余时间)`。用户取消后，已发生的写副作用不会自动撤销，需要查询幂等执行结果并决定是否补偿。

## 7. 重试分类

- 模型 429/网络短暂失败：指数退避 + jitter。
- Structured Output 不合法：有限次修复，保留原始输出用于审计。
- 无权限/审批过期：不重试。
- 写工具超时：不盲目重试，先按幂等键查询状态。

## 8. 多 Agent 的边界

第一版实现可独立评测的层级式多 Agent Subgraph，但不实现开放式群聊、Agent 自主创建 Agent、无上限反思或无边界任务转交。增加 Specialist 的条件是职责、工具权限、输出契约和评测标准能够清晰分离，而不是为了增加 Agent 数量。
