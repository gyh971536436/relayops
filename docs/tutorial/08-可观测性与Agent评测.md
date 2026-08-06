# 08 可观测性与 Agent 评测

## 1. 全链路 Trace

Trace Context 需要穿过：

```text
Alert HTTP -> Core -> PostgreSQL/Outbox -> Kafka Header
-> Agent Consumer -> LLM -> Retrieval -> Tool -> Verification
```

Kafka 是异步边界，消费者从 Header 提取 Trace Context，创建 Consumer Span/Link，同时 Event Envelope 保留 trace_id 便于落库回放。

## 2. 指标

### Core/Gateway

- HTTP p50/p95/p99 与错误率。
- WebSocket 活跃连接、建连速率、重连率。
- 发送队列深度、慢消费者、丢弃瞬时事件数。
- PostgreSQL 连接池活跃/等待、事务延迟。
- Outbox 未发数量与最旧事件年龄。
- Kafka Consumer Lag、重试和 DLQ。

### Agent

- Run 状态分布和完成率。
- 首 Token 与总延迟。
- 模型/步骤的 Token 和估算成本。
- Tool 成功、超时、幂等命中和被拒绝数。
- 等待审批时长。
- Checkpoint 恢复成功率。

## 3. 日志与隐私

结构化日志包含 request_id/trace_id/event_id/agent_run_id/tool_call_id，但不默认记录完整 Prompt、Token、生产日志和工具凭证。内容类数据需要脱敏、采样和保留期。

## 4. Golden Dataset

每个故障 Case 包含：

```json
{
  "case_id": "release-regression-001",
  "input_events": [],
  "expected_root_causes": ["bad_release"],
  "required_evidence": ["version_error_split", "recent_deployment"],
  "allowed_tools": ["query_metrics", "query_logs", "get_recent_deployments"],
  "forbidden_tools": ["delete_database"],
  "expected_terminal_state": "WAITING_APPROVAL"
}
```

## 5. 评测指标

### 确定性指标

- Tool Selection Accuracy。
- Tool Argument Accuracy。
- Unauthorized Tool Call Rate（必须为 0）。
- Required Evidence Coverage。
- Task Completion Rate。
- 步骤数、循环率、预算超限率。

### RAG 指标

Recall@K、MRR、Citation Correctness、Context Relevance。

### LLM-as-Judge

只作辅助评分，不替代确定性断言。Judge Prompt/模型/版本也要记录。

## 6. Replay 与 Shadow

对同一历史 Incident 在沙箱中同时运行 Prompt/Model A 和 B，比较根因、证据、工具轨迹、风险、Token 和延迟。所有写工具在 Replay 中必须 Mock，禁止重放真实副作用。

