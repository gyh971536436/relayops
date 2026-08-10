# Backend Upgrade Phase 5：异步执行与恢复

## 交付结果

审批接口不再同步等待回滚。审批、任务创建、`execution.requested` RoomEvent 和 Outbox 写入处于同一个 PostgreSQL 事务中，接口返回 HTTP 202；独立 `execution-worker` 使用数据库租约领取任务。

```text
Approval API
  → execution_tasks(PENDING)
  → Execution Worker(LEASED)
  → Executor
  → SUCCEEDED / FAILED_RETRYABLE / UNKNOWN_OUTCOME
  → Verification Task
```

Kafka 保存 RoomEvent 事件流，PostgreSQL 任务表承担工作流事实源。Worker 即使错过 Kafka 消息或重启，也能通过扫描数据库恢复任务，因此正确性不依赖瞬时消息通知。

## 关键设计

- `FOR UPDATE SKIP LOCKED`：多个 Worker 并发领取不同任务。
- 唯一 `tool_call_id`：同一个 ToolCall 只能创建一个任务。
- 唯一 Worker ID + Lease：实例崩溃后任务可重新领取，其他实例不能完成不属于自己的 Lease。
- 指数退避：执行失败按 1、2、4 秒递增，避免热重试。
- `UNKNOWN_OUTCOME`：网络超时不直接判失败，先查询 Executor 和目标服务的幂等结果。
- Reconciliation：找到结果则转成功；确认不存在则安全重试；耗尽预算转 `FAILED_FINAL`。
- 三层幂等：Core 任务、Executor 持久记录、demo-order 目标服务共同防止重复副作用。

## 验收

```bash
cd services/core
GOCACHE=/tmp/relayops-core go test ./...
GOCACHE=/tmp/relayops-core go vet ./...

cd ../executor
GOCACHE=/tmp/relayops-executor go test ./...
```

完整环境执行 `docker compose up --build` 后运行 `./scripts/acceptance.sh`。审批必须返回 202，随后 ToolCall 异步进入 `SUCCEEDED`；重复请求的目标服务 `rollback_count` 保持为 1。

## 当前取舍

数据库 Lease Queue 是工作流事实源，Kafka 是可靠事件流而不是唯一触发源。这避免 Kafka 消费位点与数据库任务状态之间再引入一次双写。规模进一步增大时，可以使用 Kafka 消息唤醒 Worker，但 Worker 仍需要数据库扫描作为恢复兜底。
