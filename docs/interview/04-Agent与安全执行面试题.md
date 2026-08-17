# 04 Agent 与安全执行面试题

## 1. 为什么使用层级式多 Agent，而不是一个大 Agent？

**为什么问**：判断多 Agent 是解决真实任务分解，还是为了技术包装。

**回答主线**：

- 故障调查天然包含指标、日志、发布和 Runbook 等可并行、权限不同的任务。
- Specialist 的输入输出统一为 `InvestigationResult`，便于独立测试、限权、超时和评测。
- Coordinator 负责计划与综合判断，不直接混用所有工具。
- 单分支失败可以降级成 `PARTIAL`，其他分支仍贡献证据。
- 代价是更多模型调用、延迟、Token 成本和状态合并复杂度；简单事件不应固定调用全部 Agent。

**想听到的答案**：多 Agent 的理由应是并行性、权限隔离、可评测性和上下文边界，而不是“Agent 越多越智能”。

**追问**：什么时候应该退回单 Agent？

答：任务短、工具少、强顺序依赖、上下文共享成本高，或者多次模型调用收益不能覆盖延迟和费用时，应使用单 Agent 或确定性工作流。

## 2. LangGraph 在项目里解决了什么？不用它能不能做？

**为什么问**：检查你理解框架价值，而不是只会写 API。

**回答主线**：

- 图中显式定义 Coordinator、四个并行 Specialist、Aggregator 和 Diagnose 节点及依赖关系。
- `Annotated[list, operator.add]` 合并并行结果，统一状态在节点之间传递。
- 框架让流程结构、并行分支和结束条件可读。
- 完全可以用 `asyncio.gather` 和自定义状态机实现；LangGraph 的价值在流程演进、持久化 Checkpoint、Interrupt 和可观测生态。
- 当前 Durable Worker 默认使用共享 PostgreSQL Checkpoint；Legacy 图只作为离线回归基线，不能把两套路径长期在线双跑。

**想听到的答案**：能说清框架替代方案和当前实际使用范围。

## 3. 单个 Specialist 失败时系统如何处理？

**为什么问**：考查部分失败语义和故障隔离。

**回答主线**：

- 每个分支在 `_specialist` 内捕获工具或推理异常。
- 失败分支返回 `PARTIAL`、置信度 0 和 remaining question，而不是向上抛出终止全图。
- Aggregator 合并其他成功分支的证据。
- 最终诊断标记 `PARTIAL` 并暴露缺失分支，避免伪装成完整结论。
- 整个 Run 仍受统一 Deadline 控制；全局超时转 `TIMED_OUT`。

**想听到的答案**：降级后必须暴露不完整性，不能悄悄忽略失败并给出高置信结论。

**追问**：如果 Metrics 是判断恢复的关键证据却失败呢？

答：不同步骤应设置必要证据策略。诊断可允许部分证据，但高风险执行或恢复确认必须 fail closed：缺少关键指标就不能批准自动完成。

## 4. 如何减少 Agent 幻觉并让诊断可审计？

**为什么问**：判断你是否只依赖 Prompt，而没有数据和系统约束。

**回答主线**：

- 工具返回结构化 Evidence，每条含 `evidence_id`、source、时间和 attributes。
- Aggregator 确定性按 ID 去重，不让模型重写原始证据。
- 最终 Diagnosis 使用结构化模型，并只能引用聚合后的 Evidence ID。
- 记录 AgentStep、模型、Prompt 版本、Deadline 和输出，便于回放。
- 同时保留 limitations、counter evidence 和 remaining questions，避免只有单向支持证据。
- 结构化输出降低格式漂移，但不保证事实正确，仍需要来源质量和离线评测。

**想听到的答案**：Prompt 只是其中一层；还需要工具边界、数据来源、结构化校验、持久记录和评测。

## 5. 当前 Runbook 检索属于真正的 RAG 吗？有什么局限？

**为什么问**：识别你是否诚实理解演示实现与生产方案的差距。

**回答主线**：

- 阶段 5 已实现版本化文档/Chunk、PostgreSQL + pgvector Hybrid Retrieval 和 PostgreSQL FTS 降级。
- 检索前按 tenant、service、environment、verified 和 source 权限过滤；结果携带 Chunk、版本、内容哈希、分数分解和 Citation。
- 为了保持离线评测可复现，当前默认 embedding 仍是 64 维确定性哈希向量，不应宣称等同于真实模型 embedding。
- 已增加 Precision@K、Recall@K、MRR 和 Citation Accuracy 评测；真实 embedding、增量索引和更大规模延迟验证仍是后续工作。

**想听到的答案**：准确描述已实现边界，并能给出从 Demo 到生产的可执行演进路径。

**追问**：为什么第一版不直接上独立向量数据库？

答：数据规模和查询负载尚未证明需要额外系统。PostgreSQL/pgvector 可以先降低运维和一致性成本，等召回规模、延迟或索引隔离需求出现后再评估专用向量库。

## 6. 为什么默认提供 deterministic Reasoner？

**为什么问**：考查可测试性、演示稳定性和模型依赖管理。

**回答主线**：

- 没有 API Key、网络或额度时仍能复现完整业务闭环。
- 自动测试输出稳定，便于验证图结构、回调和状态机，而不是被模型随机性干扰。
- 真实模型模式用于验证推理能力，确定性模式用于验证系统能力，两者通过 Reasoner 接口隔离。
- 生产评测必须使用真实模型和固定数据集，deterministic 不能代表模型质量。

**想听到的答案**：区分工作流正确性测试和模型质量评测。

## 7. 为什么 Agent 不能直接执行回滚？

**为什么问**：这是 Agent 安全设计的核心题，关注 Prompt Injection 和权限最小化。

**回答主线**：

- LLM 输出具有概率性，输入还可能包含恶意日志、Runbook 或用户消息。
- Agent 只生成结构化 ToolCall，没有目标系统凭证。
- Core 管理审批状态和身份，Executor 才持有受限凭证。
- Executor 只接受注册工具和固定参数策略，不支持任意 Shell。
- L3 操作必须人工审批，执行过程留审计事件。
- 提案带版本、规范化哈希、证据引用和过期时间；Core 审批时重新计算哈希，参数修改必须生成新版本。
- LangGraph Interrupt 只表示暂停位置，恢复不能信任裸 `approved=true`；Approval 表才是审批事实。
- 这是“能力与权限分离”：模型可建议，但不能成为授权边界。

**想听到的答案**：不能只说“加一个 Prompt 禁止危险操作”；真正的安全边界必须在模型之外由确定性代码和权限系统执行。

## 8. Human-in-the-loop 是如何落地的？

**为什么问**：检查“人工审批”是否只是前端按钮。

**回答主线**：

- ToolCall 和 Approval 都持久化，审批有 `PENDING/APPROVED/REJECTED/EXPIRED` 语义。
- 审批要求用户属于 Incident Room，并检查过期时间。
- `expected_version` 防止两名用户基于旧状态同时决策。
- 决策、人员、理由和时间进入数据库及 RoomEvent，可审计和断线恢复。
- 当前权限只到 Room 成员，生产应增加 Approver 角色、双人审批和职责分离。
- 阶段 6 已补充固定 Policy Gate、Prompt Injection 拒绝和 proposal hash 绑定，审批通过后才创建唯一 ExecutionTask。

**想听到的答案**：审批应是后端状态机、权限检查和审计链路，不是 UI 确认框。

## 9. 为什么要做三层幂等？

**为什么问**：考查跨服务调用的超时重试和副作用边界。

**回答主线**：

- Core 用唯一 `idempotency_key` 防止同一 Incident 生成重复回滚提案。
- Executor 用同一 key 序列化执行并缓存结果，重复调用返回 replay。
- demo-order 在最终副作用处再次校验 key，在单进程生命周期内保护 rollback count。
- 每一跳都可能出现“下游成功、上游没收到响应”，只在入口幂等不够。
- Executor 的演示账本可通过状态文件恢复，Core 以版本化 proposal hash 和 ExecutionTask 唯一键做前置幂等；超时进入 `UNKNOWN_OUTCOME`，先 Lookup 对账再决定重试。

**想听到的答案**：幂等要放在最接近副作用的位置，同时中间层保留结果以改善可恢复性和响应一致性。

## 10. 为什么执行成功后还需要 Verification Agent？

**为什么问**：判断你是否把技术动作完成等同于业务目标完成。

**回答主线**：

- Executor 返回 200 只表示命令被接受或回滚接口成功，不证明新版本已生效、流量已切换或 SLO 已恢复。
- Verification Agent 只读查询执行后的指标，分别记录命令成功、目标状态收敛和 SLO 恢复；只有 version=v41、样本数 ≥100、5xx ≤1% 且命令成功才判定 recovered。
- 样本数门槛防止用极少请求得出错误结论。
- 未满足条件返回 `PARTIAL`，不能提前宣布恢复。
- 生产上应使用观察窗口、基线对比、多指标和连续稳定条件，而非单次采样。

**想听到的答案**：命令成功、状态收敛和业务效果是三个阶段；自动化必须用业务 SLO 闭环。

## 11. Agent 的 Deadline、Token Budget 和 Tool Budget 如何设计？

**为什么问**：考查成本控制和失控防护。

**回答主线**：

- Run 请求带 Deadline、最大工具调用数和 Token Budget，Core 也持久化预算字段。
- 当前图使用 `asyncio.timeout` 执行统一 Deadline，超时转 `TIMED_OUT`。
- 预算应该由 Coordinator 分配给分支，并在每次模型/工具调用前原子扣减。
- 取消信号应沿 Core → Agent → HTTP Tool 传播，避免上游超时后下游继续消耗资源。
- 当前 max tool calls/token budget 主要是契约，严格扣减尚需补充，面试中应主动说明。

**想听到的答案**：不把“配置了字段”说成“已经强制执行”；能指出预算执行和取消传播的实际缺口。

## 12. 如何评测这个 Agent 系统？

**为什么问**：Agent 系统如果只看 Demo，很难判断质量和回归。

**回答主线**：

- 分层评测：检索、工具、Specialist 分析、证据聚合、最终诊断、安全策略和恢复验证分别评估。
- 指标示例：Recall@K、证据引用准确率、根因 Top-1、错误工具调用率、审批绕过率、部分失败恢复率、完成延迟和 Token 成本。
- 构建带标准答案的故障数据集，包括正常、发布回归、依赖异常、证据冲突和 Prompt Injection。
- 记录模型与 Prompt 版本，回放相同输入做回归比较。
- 对高风险操作重点看 False Positive；宁愿转人工，也不能错误自动执行。

**想听到的答案**：既评模型质量，也评系统可靠性、安全性、成本和延迟；不同环节要能定位失败原因。
