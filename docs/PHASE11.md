# Phase 11：Agent Trace 与可观测性

Phase 11 提供两层观测能力：Prometheus 用于聚合趋势，PostgreSQL Trace 用于单次 Run 的审计和回放。

## Trace

- W3C `traceparent` 从 Alert HTTP 传播到 RoomEvent、Outbox、Agent Task、Callback、Tool、Approval、Execution 和 Verification。
- `agent_trace_events` 使用 `(agent_run_id,event_key)` 幂等，保存父事件、Stage、Skill、Tool/Checkpoint 引用和脱敏属性。
- `agent_model_calls` 只保存请求/响应 SHA、模型/Prompt 版本、Token、耗时和状态，不保存完整 Prompt/Response。
- Trace 属性会移除 token、secret、password、authorization、prompt 和原始 content。

接口：

```text
GET /api/v1/agent-runs/{runID}/trace
GET /api/v1/agent-runs/{runID}/metrics-summary
GET /metrics
```

Core 会将带同一 `trace_id` 的 HTTP Server Span 以 OTLP/HTTP JSON 导出到 Collector；导出是 best-effort，观测系统不可用不会影响 Incident API。Compose 同时增加 Prometheus 和 Grafana；Grafana 地址为 `http://localhost:3001`。
