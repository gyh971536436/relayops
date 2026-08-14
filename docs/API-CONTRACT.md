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

客户端按 `event_id` 去重、按 `room_seq` 排序。重连 Cursor 只能表示从序号 1 开始连续收到的最高水位，不能直接采用乱序事件中的最大 `room_seq`；发现缺口时调用事件列表 API 补拉，不把 WebSocket 当作可靠存储。

事件补拉使用 `GET /api/v1/incidents/{incidentID}/events?after_seq={cursor}&limit=100`，响应除 `data` 外还包含：

```json
{"page":{"after_seq":10,"next_after_seq":42,"has_more":false}}
```

连接顺序是“先订阅 WebSocket，再从连接前 Cursor 走 HTTP Replay”。Hub 只推新事件，历史页不会占用连接的有界实时队列。

## 团队归属与参与者

- `GET /api/v1/incidents/{incidentID}/collaboration`：返回固化的 Owner Team、路由原因与参与者。
- `POST /api/v1/incidents/{incidentID}/participants`：邀请 `user_id` 并指定角色。
- `PATCH /api/v1/incidents/{incidentID}/participants/{userID}`：修改角色。
- `DELETE /api/v1/incidents/{incidentID}/participants/{userID}`：移除参与者。

Incident 角色为 `COMMANDER / RESPONDER / OBSERVER`。修改操作只能由后端判定的 Admin 或本 Incident Commander 执行，且不能移除最后一名 Commander。审批要求 Incident `COMMANDER/RESPONDER` 身份，高风险审批再叠加系统 `APPROVER/ADMIN` 身份。新增审计事件：`incident.routed / incident.participant_added / incident.participant_role_changed / incident.participant_removed / incident.escalated`。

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
- `GET /internal/v1/executions/{idempotencyKey}`：查询 Executor 或目标服务的幂等执行记录，仅用于 UNKNOWN_OUTCOME 对账。
- `POST /internal/v1/rollback`：Executor 到 demo-order 的幂等回滚接口。
- `POST /api/v1/verifications`：Agent 服务保留的直接验证兼容接口；生产主链路由 Core 创建持久 Verification AgentTask。兼容接口与 `/api/v1/runs*` 都要求 `X-RelayOps-Internal-Token`，且回调地址只能指向配置的 Core `/internal/v1/*`，防止 SSRF 和无限匿名任务。

新增 RoomEvent：`tool.call.proposed / approval.requested / approval.decided / execution.requested / execution.completed / execution.unknown / execution.retry_scheduled / execution.dead / agent.verification.completed`。

## Alert Webhook

`POST /internal/v1/alerts` 要求 `X-RelayOps-Alert-Token`。同一 `source + fingerprint` 的重复 FIRING 返回同一个 Alert 和 Incident，不重复产生 RoomEvent。

```json
{
  "source": "demo-alertmanager",
  "fingerprint": "order-service:5xx:v42",
  "status": "FIRING",
  "title": "order-service 5xx rate high",
  "severity": "SEV1",
  "service_name": "order-service",
  "environment": "staging",
  "labels": {"version": "v42"}
}
```

首次创建返回 201；幂等重试返回 200。RESOLVED 只产生 `alert.resolution_candidate`，不直接修改 Incident 为 RESOLVED。

### AlertEnvelopeV1 异步入口

`POST /internal/v1/alert-events` 使用相同的 `X-RelayOps-Alert-Token`，请求契约见 `packages/contracts/alert-envelope-v1.schema.json`。接收事务只写不可变 `alert_events` 和 Raw Outbox，统一返回 `202 Accepted`：

```json
{"data":{"event_id":"uuid","status":"RECEIVED","created":true}}
```

相同 `tenant_id + source + source_event_id` 重试返回同一个 Event ID 且 `created=false`。后续由 Raw Normalizer 和 Normalized Projector Consumer 处理。设置 `ALERT_ASYNC_ENABLED=true` 可以让旧 `/internal/v1/alerts` 也走该异步链路；默认关闭以保持现有 API 响应兼容。

Normalized Projector 使用确定性 Group Key 形成 AlertGroup，经过 `group_wait` 后创建或关联 Incident。房间成员通过 `GET /api/v1/incidents/{incidentID}/alert-groups` 查询 Group、成员、拓扑抑制关系和版本化 CorrelationDecision。

## Durable Agent Worker

Core 在 AgentRun 事务中创建持久 AgentTask。Worker 使用 `X-RelayOps-Internal-Token` 调用：

```text
POST /internal/v1/agent-tasks/claim
POST /internal/v1/agent-tasks/{taskID}/heartbeat
POST /internal/v1/agent-tasks/{taskID}/checkpoints
POST /internal/v1/agent-tasks/{taskID}/complete
POST /internal/v1/agent-tasks/{taskID}/fail
```

无任务时 Claim 返回 204。Checkpoint 阶段为 `PLAN / INVESTIGATE / AGGREGATE / DIAGNOSE / COMPLETE / VERIFY`。任务更新必须携带领取它的 `worker_id` 和 `fencing_token`；租约过期重领会增加 token，旧 Worker 的 Heartbeat、Checkpoint、Agent Step、Complete 和 Fail 返回 `409 CONFLICT`。

用户可调用 `POST /api/v1/agent-runs/{runID}/cancel` 取消仍处于 PENDING/RUNNING 的调查。

## Tool Invocation Audit

`POST /internal/v1/tool-invocations` 要求 `X-RelayOps-Internal-Token`。Agent 使用该接口记录 Tool Policy 的允许/拒绝决定、参数哈希、Skill/Tool 版本、耗时和结构化结果摘要。

`invocation_key` 幂等；使用相同 Key 但不同参数 SHA-256 会返回冲突。敏感参数必须在调用该接口前完成脱敏。

## Trace and Metrics

- `GET /api/v1/agent-runs/{runID}/trace`
- `GET /api/v1/agent-runs/{runID}/metrics-summary`
- `GET /metrics`
- `POST /internal/v1/trace-events`
- `POST /internal/v1/model-calls`

内部 Trace/Model Call 接口要求 Agent Token。完整 Prompt、响应和生产日志不得进入请求。

## Feedback and Artifact Releases

- `POST /api/v1/agent-runs/{runID}/feedback`
- `POST /api/v1/artifact-releases`
- `POST /api/v1/artifact-releases/{releaseID}/transition`

Artifact 管理要求 Admin。进入 ACTIVE 必须包含 Eval Report、安全 Validation/Holdout 指标和显式人工批准。

## Asynchronous Execution

L3 Approval 要求 Approver/Admin。APPROVED 请求返回 `202 Accepted`，并在同一数据库事务创建 ExecutionTask；结果通过 `execution.requested / execution.completed / execution.unknown / execution.retry_scheduled / execution.dead` RoomEvent 发布。`UNKNOWN_OUTCOME` 只允许查询 Executor/目标服务幂等记录，不进行盲重试；最后一次 Worker Lease 过期会收敛到 DEAD。
