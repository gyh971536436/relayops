# Phase 2：可靠消息链路

第二阶段把第一阶段的实时事件升级为可恢复的可靠发布链路：业务数据、房间事件和 Outbox 在同一 PostgreSQL 事务中提交；独立 Relay 再把 Outbox 发布到 Kafka/Redpanda。

## 已实现

- `room_events` 写入成功时，同一事务写入 `outbox_messages`。
- Relay 使用 `FOR UPDATE SKIP LOCKED` 抢占消息租约，支持多个 Relay 实例并行工作。
- 发布成功进入 `PUBLISHED`；发布失败回到 `PENDING`，超过最大尝试次数进入 `DEAD`。
- `inbox_messages(consumer_name, event_id)` 提供消费端去重原语。
- `internal/messaging` 提供 transport-neutral Relay、Kafka Publisher，以及可替换的 fake publisher。
- `cmd/relay` 是独立 relay 进程；Compose 中的 `outbox-relay` 使用同一 Core 镜像运行它。

## 设计原因

如果先写数据库再发 Kafka，进程可能在两步之间崩溃，导致房间事件已经存在但消息永远没有发布。Outbox 把“需要发布”变成事务数据，Relay 重启后可以继续扫描，因此语义是至少一次投递。

Relay 在 Kafka 成功后崩溃，消息可能被再次发布；消费者必须先用 Inbox 或业务唯一键去重，再执行副作用。这是“至少一次 + 幂等消费”，不是假装实现 exactly-once。

## 本地验收（不需要 Docker）

```bash
cd services/core
GOCACHE=/tmp/relayops-gocache go test ./...
GOCACHE=/tmp/relayops-gocache go vet ./...
```

`internal/messaging/relay_test.go` 使用 fake repository/publisher 验证成功发布和失败重试，不依赖 PostgreSQL 或 Kafka。

## 集成验收（有 Compose 时）

```bash
docker compose up --build
docker compose logs -f outbox-relay
```

创建 Incident 或发送消息后，在 PostgreSQL 中检查：

```sql
SELECT event_type, status, attempts, published_at
FROM outbox_messages ORDER BY created_at DESC;
```

停止 `outbox-relay`、继续创建消息、再启动 Relay，验证积压消息最终变成 `PUBLISHED`。重复启动多个 Relay，验证同一条消息不会被两个 worker 同时持有租约。
