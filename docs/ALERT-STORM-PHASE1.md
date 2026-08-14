# 告警风暴升级阶段 1：流式接入与归一化

## 1. 已实现链路

```text
POST /internal/v1/alert-events
  → alert_events(RECEIVED) + Outbox，同一 PostgreSQL 事务
  → Outbox Relay
  → alerts.raw.v1
  → Normalizer Consumer + Inbox
  → alert_events(NORMALIZED) + Normalized Outbox，同一事务
  → Outbox Relay
  → alerts.normalized.v1
  → Projector Consumer + Inbox
  → 旧 Alert/Incident/RoomEvent 兼容投影 + alert_events(PROJECTED)，同一事务
  → Redis Pub/Sub 尽力广播 RoomEvent
```

阶段 1 初始提交没有实现 AlertGroup；阶段 2 已将 Normalized Projector 替换为 `AlertEvent → AlertGroup → Incident`。本文件保留阶段 1 的接入与消息可靠性说明，当前关联语义以 `docs/ALERT-STORM-PHASE2.md` 为准。

## 2. API

### 新 V1 异步入口

`POST /internal/v1/alert-events` 要求 `X-RelayOps-Alert-Token`，成功统一返回 `202 Accepted`：

```json
{
  "data": {
    "event_id": "91a7377e-c21b-54e2-87d9-0bbb290edcd2",
    "status": "RECEIVED",
    "created": true
  }
}
```

重复提交相同 `tenant_id + source + source_event_id` 返回原 Event ID，`created=false`，不会重复写 Raw Outbox。

请求契约见 `packages/contracts/alert-envelope-v1.schema.json`。请求上限仍为 64 KiB。

### 旧入口兼容

`POST /internal/v1/alerts` 默认保持原有同步行为和 `200/201` 响应。设置：

```text
ALERT_ASYNC_ENABLED=true
```

后，旧请求会经过 Legacy Adapter 并返回 `202` Receipt。旧格式没有独立 Delivery ID，所以 Adapter 使用 `fingerprint + status` 形成事件身份；需要完整重触发和事件时间语义的调用方必须迁移 V1 入口。

## 3. Topic 与 Consumer Group

| 阶段 | Topic | Key | Consumer Group |
|---|---|---|---|
| Raw | `alerts.raw.v1` | `tenant_id:source` | `relayops-alert-normalizer-v1` |
| Normalized | `alerts.normalized.v1` | `tenant_id:service:alert_class` | `relayops-alert-projector-v1` |
| Raw Retry | `alerts.raw.v1.retry` | 保留原 Key | 独立 Retry Group |
| Normalized Retry | `alerts.normalized.v1.retry` | 保留原 Key | 独立 Retry Group |
| DLQ | `alerts.dlq.v1` | 保留原 Key | 人工检查/后续重放 |

Raw 使用 Source Key 保证同一来源相对有序；Normalized 暂时按 Service + Alert Class 分区，为阶段 2 的 Group Key 重分区预留边界。

## 4. 可靠性语义

- 接入：`alert_events` 与 Raw Outbox 原子提交，Broker 故障只造成 Outbox 积压。
- 消费：业务事务成功后才手动提交 Offset。
- 重放：Inbox 主键 `(consumer_name,event_id)` 吸收 Offset 提交前崩溃造成的重复消费。
- Retry：可恢复错误最多重试 3 次，使用消息中的 `x-not-before-unix-ms` 实现 1/2/4 秒退避。
- DLQ：非法契约、首条即 RESOLVED 等永久业务错误直接进入 DLQ，并将 AlertEvent 标为 FAILED。
- 实时广播：Projector 提交事务后通过 Redis Pub/Sub 尽力广播；广播失败不回滚业务事实，客户端用 `room_seq` 补拉。
- 不承诺 exactly-once；系统承诺 at-least-once 传输与幂等业务效果。

## 5. 指标与健康检查

Core `/metrics` 新增：

```text
relayops_alert_events{state="received|normalized|projected|failed"}
relayops_alert_stage_oldest_age_seconds{stage="received|normalized"}
```

其中阶段积压数量和最老年龄是业务层 Lag，不依赖 Kafka 客户端对 Consumer Group Lag 的估算。

`alert-consumer` 每 10 秒向 `service_heartbeats` 写入处理、重复、重试和 DLQ 累计值；容器健康检查验证最近是否存在新鲜心跳。

真正的 Kafka Partition Lag、处理速率和分区热点将在阶段 6 通过 Broker 指标与压测报告补齐，当前不能把业务积压 Gauge 描述成 Kafka Offset Lag。

## 6. 本地启动

完整 Compose：

```bash
docker compose up --build -d postgres redis redpanda core outbox-relay alert-consumer
docker compose ps
docker compose logs -f alert-consumer
```

不使用 Docker 时分别启动：

```bash
make core
make alert-consumer
```

还必须运行 `outbox-relay`，否则事件会可靠停留在 Outbox，不会进入 Redpanda。

## 7. 手工验收

从阶段 0 Fixture 取第一条发送：

```bash
head -n 1 benchmarks/reports/fixtures/alert-storm-v1.jsonl > /tmp/relayops-alert.json
curl -i -X POST http://localhost:8080/internal/v1/alert-events \
  -H 'X-RelayOps-Alert-Token: local-alert-webhook-secret' \
  -H 'Content-Type: application/json' \
  --data-binary @/tmp/relayops-alert.json
```

再次发送应得到同一 Event ID 和 `created=false`。等待消费者处理后检查：

```sql
SELECT id,tenant_id,source,source_event_id,processing_status,normalized_at,projected_at,last_error
FROM alert_events ORDER BY created_at DESC LIMIT 10;

SELECT consumer_name,count(*)
FROM inbox_messages
WHERE consumer_name LIKE 'relayops-alert-%'
GROUP BY consumer_name;

SELECT topic,status,count(*)
FROM outbox_messages
WHERE topic LIKE 'alerts.%'
GROUP BY topic,status;
```

预期状态最终为 `PROJECTED`，Raw/Normalized 两个 Consumer 各有一条 Inbox，重复 HTTP 请求不增加 Outbox。

## 8. 自动测试

```bash
cd services/core
GOCACHE=/tmp/relayops-go-build-cache go test ./...

docker compose config --quiet
git diff --check
```

## 9. 回退

- 保持 `ALERT_ASYNC_ENABLED=false`：旧入口继续同步工作。
- 停止 `alert-consumer`：已接收 V1 事件停留在 PostgreSQL/Outbox/Topic，可恢复，不会丢失。
- 恢复 Worker 后会从已提交 Offset 继续；Inbox 防止重复副作用。
- Migration 015 是 additive，不需要删除旧 `alerts` 数据。

## 10. 已知边界

- 暂未实现 Alertmanager/Grafana 专用 Payload Adapter；当前支持统一 V1 和旧 RelayOps AlertInput。
- 暂未实现 AlertGroup、Inhibition 和拓扑关联。
- Retry Topic 的延迟由 Consumer 按消息 Deadline 等待，不是 Broker 原生延迟队列。
- DLQ 暂无管理页面和自动重放 API。
- Kafka Offset Lag 和多分区容量数据需在阶段 6 实测。
