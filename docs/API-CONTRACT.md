# API 与事件契约

## 统一错误

```json
{"error":{"code":"CONFLICT","message":"invalid or stale state transition"}}
```

错误码：`VALIDATION / UNAUTHORIZED / FORBIDDEN / NOT_FOUND / CONFLICT / INTERNAL`。

## 消息请求

```json
{"client_message_id":"browser-generated-uuid","content":"v42 errors are isolated to one pool"}
```

首次写入返回 HTTP 201 和 `created=true`；同一用户重试相同 ID 返回 HTTP 200、同一个 Event、`created=false`。

## WebSocket 事件

```json
{
  "event_id":"uuid",
  "room_id":"uuid",
  "room_seq":12,
  "event_type":"message.created",
  "actor_type":"USER",
  "actor_name":"Lin Chen",
  "payload":{"content":"v42 errors are isolated to one pool"},
  "created_at":"2026-08-06T01:00:00Z"
}
```

客户端按 `event_id` 去重、按 `room_seq` 排序。发现序号缺口时调用事件列表 API 补拉，不把 WebSocket 当作可靠存储。

## Agent Run

- `POST /api/v1/incidents/{incidentID}/agent-runs`：创建只读调查，返回 HTTP 202。
- `GET /api/v1/incidents/{incidentID}/agent-runs/latest`：读取最近一次 Run。
- `GET /api/v1/agent-runs/{runID}/steps`：读取可审计步骤。
- `POST /internal/v1/agent-runs/{runID}/steps`：Agent Runtime 内部回调，要求 `X-RelayOps-Internal-Token`。

Run 状态还包含 `WAITING_APPROVAL / EXECUTING / VERIFYING`。同一 Incident 同时只允许一个未结束 Run。

Specialist 步骤统一包含：

```json
{
  "step_key":"specialist.metrics",
  "agent_name":"metrics",
  "step_type":"READ_TOOL",
  "status":"SUCCEEDED",
  "summary":"错误率与延迟在 v42 发布后显著升高",
  "output":{"evidence":[]},
  "occurred_at":"2026-08-06T03:00:00Z"
}
```

Agent 进展同时转换为 `agent.run.started / agent.step.completed / agent.run.completed / agent.run.failed` RoomEvent，因此沿用 `room_seq`、断线补拉和 Outbox 可靠发布能力。

## Remediation 与审批

- `GET /api/v1/incidents/{incidentID}/remediation`：查询最新 ToolCall 与 Approval。
- `POST /api/v1/approvals/{approvalID}/decision`：提交 `decision`、`expected_version`、`reason`。
- `POST /internal/v1/executions`：Core 到白名单 Executor 的内部接口。
- `POST /internal/v1/rollback`：Executor 到 demo-order 的幂等回滚接口。
- `POST /api/v1/verifications`：触发只读 Recovery Verification Agent。

新增 RoomEvent：`tool.call.proposed / approval.requested / approval.decided / tool.call.completed / agent.verification.completed`。
