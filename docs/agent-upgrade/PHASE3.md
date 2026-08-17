# 阶段 3：Supervisor、Specialist 子图与 Topology Agent

## 目标

将原来“Planner 生成全部 ToolCall，再并行执行”的模型升级为结构化
Supervisor + Specialist 子图。专家之间不共享完整对话，只通过
`SpecialistRequest`、`SpecialistResult` 和 Evidence Ledger 交换信息。

## 实现结果

### Supervisor 路由

Supervisor 按 Skill Manifest 和故障类型选择最小专家集合：

| Skill | 专家 | 工具 |
| --- | --- | --- |
| release_regression | Metrics、Logs、Change | metrics、logs、deployments |
| database_pool_saturation | Metrics、Logs、Runbook | metrics、logs、runbooks |
| dependency_failure | Metrics、Logs、Topology | metrics、logs、topology |
| 无明确 Skill | Metrics、Logs、Change、Runbook | 保留历史通用覆盖 |

每个专家本阶段只执行一个工具；Supervisor 统一传播 Run Deadline、全局 Tool/Token
预算和并发上限，专家失败转换为 `PARTIAL`，不会取消其他专家。

### 专家边界

`services/agent/app/agents/` 中的专家只接收结构化 Request：

- Metrics：指标趋势和异常幅度；
- Logs：错误簇和首次出现时间；
- Change：发布/配置变更；
- Topology：依赖调用边和故障传播；
- Runbook：已审核处置手册。

工具仍经过 GovernedTools、Harness、Bulkhead、Deadline 和 Skill Allow-list。专家
不能通过修改自然语言或 Request 扩大自己的工具权限。

### Topology 只读能力

新增 `query_topology`，同时支持：

- Agent 内部 HTTP transport；
- MCP Streamable HTTP transport；
- demo-order Fixture。

Evidence 使用统一 Schema，属性包含 `source_service`、`target_service`、`relation`、
`latency_ms`、`error_rate` 和 claim 信息。Fixture 覆盖单依赖、级联超时、无关噪声和
不完整拓扑；最终仍由 Evidence Ledger 去重、冲突检测和引用校验。

## 实际验收结果

### 测试

- Agent 全量测试：`78 passed`；
- demo-order Go 测试：`go test ./...` 通过；
- 覆盖 Supervisor 路由、专家并行顺序、部分失败、Topology 场景、预算和越权工具。

### Tool Calls 对比

阶段 0 基线与阶段 3 的确定性评测结果：

| Split | 阶段 0平均 Tool Calls | 阶段 3平均 Tool Calls | 变化 |
| --- | ---: | ---: | ---: |
| Validation | 3.8333 | 3.2917 | -14.1% |
| Holdout | 3.8333 | 3.5000 | -8.7% |

Legacy/LangGraph 离线对比仍保持根因和 Citation 一致率 `1.0 / 1.0`；Topology
新增为只读证据，不改变 Core API、审批和 Executor。

## 本阶段边界

本阶段不增加 RAG、不实现有界重规划、不引入 Critic 辩论，也不改变高风险动作闭环。
专家的“智能”只体现在职责和路由边界，最终诊断仍必须引用 Ledger 中的 Evidence。
