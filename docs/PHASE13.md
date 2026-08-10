# Phase 13：安全异步执行与 RBAC

审批不再同步调用 Executor。批准事务原子完成：

```text
Approval=APPROVED
→ ToolCall=QUEUED
→ ExecutionTask=PENDING
→ execution.requested RoomEvent/Outbox
→ HTTP 202
```

Core Execution Worker 使用 PostgreSQL `FOR UPDATE SKIP LOCKED` 和 Lease 领取任务。执行成功后创建 Verification AgentTask；明确可重试错误进入延迟重试，网络错误、Executor 5xx 和成功响应解析失败进入 `UNKNOWN_OUTCOME`，4xx 策略错误进入最终失败。最后一次 Lease 过期会被回收为 `DEAD`，不会永久卡在 `LEASED`。

Executor 使用挂载卷中的原子 JSON 状态账本持久化幂等结果。同一 Idempotency Key 和相同请求返回 Replay；相同 Key 配不同请求 SHA 返回 409。本地账本未命中时，对账接口会继续查询目标服务的幂等执行记录，以覆盖“副作用成功、Executor 写账本前崩溃”的窗口。Executor 仍只注册 `rollback_demo_deployment`，不提供 Shell。

RBAC：

- Viewer：只读。
- Responder：协作和启动调查。
- Approver：可审批 L3。
- Admin：审批、Artifact 管理和策略发布。

Core 在审批事务中从数据库重新读取角色、Incident 状态和 Tool Risk，不信任模型提供的风险字段。Demo 用户仅为本地验收被设为 Admin。
