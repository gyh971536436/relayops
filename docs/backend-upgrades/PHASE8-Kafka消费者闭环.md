# Phase 8：Kafka/Redpanda Consumer 闭环

## 目标

把原来的“PostgreSQL Outbox → Kafka/Redpanda Producer”升级为可验收的事件驱动闭环：独立 Consumer Group 消费房间事件，使用 Inbox 去重，在 PostgreSQL 事务内更新读模型，事务成功后再提交 Kafka Offset。

## 当前链路

```text
Core 业务事务
  ├─ room_events
  └─ outbox_messages
        ↓
Outbox Relay
        ↓
Redpanda: relayops.room-events
        ↓
event-consumer / relayops-room-projection
        ├─ Inbox 去重
        ├─ room_event_projections 读模型
        └─ 手动提交 Offset
```

## 失败语义

- JSON 不合法、缺少事件 ID 或聚合 ID：转入 `relayops.room-events.dlq`，再提交原 Offset，避免毒消息阻塞分区。
- PostgreSQL 投影失败：最多转发 3 次到 `relayops.room-events.retry`；重试仍失败后进入 DLQ。
- 投影事务成功但 Offset 提交前进程崩溃：消息会再次投递，Inbox 主键 `(consumer_name,event_id)` 使其变成无副作用重复消费。
- Offset 提交成功但投影事务未提交：代码顺序禁止这种情况，只有 `ApplyRoomEventProjection` 成功后才调用 `CommitMessages`。

## 为什么不让 Kafka 替代 PostgreSQL

Kafka 负责事件传播和消费进度，PostgreSQL 仍保存 Incident、RoomEvent、Task 和读模型事实。Execution Worker 继续从 PostgreSQL 领取任务，因为 Lease、状态机和 UNKNOWN_OUTCOME 对账需要数据库事务。Consumer 读模型可以重建，不能反过来成为审批或执行状态的唯一来源。

## 关键实现

- `services/core/cmd/event-consumer/main.go`：启动 Consumer 进程和健康心跳。
- `services/core/internal/eventconsumer/consumer.go`：两个 Reader 分别消费主 Topic 和 Retry Topic，Writer 转发 Retry/DLQ，使用 `CommitInterval=0` 手动提交。
- `services/core/internal/storage/outbox.go`：`ApplyRoomEventProjection` 在同一事务内执行 Inbox 插入和投影写入。
- `services/core/migrations/014_event_projection.sql`：读模型和 `(consumer_name,room_id,room_seq)` 唯一约束。
- `compose.yaml`：增加 `event-consumer` 服务及健康检查。

## 验收方式

完整环境启动后：

```bash
docker compose up --build -d
docker compose logs -f event-consumer
```

创建一条 Incident 消息后，检查：

```sql
SELECT consumer_name,event_id,room_id,room_seq,event_type
FROM room_event_projections
ORDER BY consumed_at DESC;
```

重复发布同一个 Outbox JSON，投影表不增加第二行；停止 PostgreSQL 后发布失败消息，恢复数据库后消息进入 retry 并最终投影；发送非法 JSON，检查 DLQ Topic 和 Consumer 日志。

当前仍未完成的生产化工作：指数延迟 Retry Topic、DLQ 人工重放接口、Consumer Lag 告警、真实 Kafka 故障注入和多分区压测。不能把本地 Compose 验收描述成生产级 Kafka 运维验证。
