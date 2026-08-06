# ADR 002：采用层级式多 Agent，而非自由对话

## 决策

Phase 3 使用 Coordinator Agent 调度 Metrics、Logs、Deploy、Runbook 四个 Specialist Agent。Specialist 通过 LangGraph 并行 Subgraph 运行，输出统一的结构化调查结果；Evidence Aggregator 确定性合并证据，最终由 Coordinator 形成诊断。

## 原因

- 故障调查天然包含可并行、工具权限不同的专业任务。
- Specialist 可设置最小工具权限并独立限制 Deadline、Token 和调用次数。
- 结构化结果比 Agent 自由对话更容易持久化、回放、测试和审计。
- 独立评测能区分检索失败、工具失败和综合判断失败。
- 单个分支超时可以降级为部分证据，不必让整个 Run 失败。

## 代价

- 需要解决并行状态合并、Deadline 传播、预算分配和部分失败语义。
- 多次模型调用会增加延迟和 Token 成本，因此 Coordinator 必须按 Incident 类型选择必要分支，而不是每次调用全部 Agent。
- 共享上下文必须限长、脱敏并保持来源，避免不同 Agent 复制大量无关信息。

## 非目标

- Agent 之间开放式群聊。
- Agent 自主创建新 Agent。
- 无上限反思、循环或任务转交。
- 让 LLM 直接执行未经审批的写操作。
