# 告警风暴升级阶段 2：确定性分组、拓扑抑制与 Incident 关联

## 1. 本阶段解决的问题

阶段 1 已经能够可靠接收和重放 AlertEvent，但 Normalized Consumer 仍按旧 `source + fingerprint` 直接创建 Incident。阶段 2 在二者之间加入确定性 Correlation Engine：

```text
AlertEvent
  → Exact Group Key
  → AlertGroup + Member + CorrelationDecision
  → group_wait
  → 根 Group 创建 Incident
  → 下游症状 Group 被抑制并关联同一 Incident
  → RoomEvent / Outbox / WebSocket
```

核心业务变化：一条 AlertEvent 不再直接等于一个 Incident；一个 Incident 可以包含多个 AlertGroup。

## 2. 数据模型

Migration `016_alert_correlation.sql` 新增：

```text
service_catalog
service_dependencies
alert_groups
alert_group_members
correlation_decisions
incident_relations（为后续人工 Merge/Unmerge 预留）
```

### AlertGroup

主要字段：

```text
tenant_id / group_key / group_key_version / generation
state = OPEN | FIRING | ACKNOWLEDGED | SILENCED | RESOLVED
service / environment / region / alert_class / severity
incident_id / inhibited_by_group_id
window_start / last_event_at / state_changed_at
ready_at / next_update_at / next_repeat_at
alert_count / version
```

### CorrelationDecision

每个事件保存一条可回放决策：

```text
NEW_GROUP
EXACT_GROUP
NEW_GENERATION
TOPOLOGY_INHIBITED
LATE_EVENT
```

决策包含 Strategy Version、Decision Hash、Confidence、Reason 和 Features。系统可以解释“为什么进入这个 Group、为什么关联这个 Incident”，而不是只保存最终结果。

## 3. Group Key

默认策略版本为 `deterministic-v1`：

```text
tenant_id
+ environment
+ region
+ service
+ alert_class
+ selected_labels(cluster, namespace)
```

以上字段先生成 Canonical JSON，再计算 SHA-256。`instance/pod` 默认不参与 Group Key，因此同一服务多个实例的相同告警会进入一个 Group；Cluster 和 Namespace 默认参与，避免跨集群错误合并。

配置：

```text
ALERT_GROUP_STRATEGY=deterministic-v1
ALERT_GROUP_LABELS=cluster,namespace
```

修改 Group Key 必须升级 Strategy Version，不能原地改变历史语义。

## 4. 时间语义

### group_wait

新 FIRING Group 先进入 `OPEN`：

```text
ready_at = processing_time + ALERT_GROUP_WAIT
```

Alert Consumer 每秒领取已到期 Group，使用 `FOR UPDATE SKIP LOCKED` 创建 Incident。默认 5 秒用于本地演示；生产通常需要根据告警频率调整。

如果 Group 在等待期间已经 RESOLVED，不创建 Incident，从源头过滤短暂抖动。

### group_interval

同一 Group 可以持续增加 `alert_count`，但 Room Timeline 更新受 `next_update_at` 限制，避免每条实例告警都广播一条协作消息。RESOLVED 和首次拓扑关联不受普通更新节流限制。

### repeat_interval

Group 创建 Incident 后设置 `next_repeat_at`。长期 FIRING 时，Flusher 产生 `alert.group.repeat_due`，然后推进下一次提醒时间；不会重复创建 Incident。

## 5. 乱序和新一代 Group

状态计算使用业务有效时间：

- FIRING：`starts_at`
- RESOLVED：优先使用 `ends_at`

因此 RESOLVED 消息先到、旧 FIRING 后到时，旧 FIRING 被记录为 `LATE_EVENT`，但不会重新打开 Group。

只有 FIRING 的有效时间晚于上一代 Group 的 RESOLVED 时间，才创建 `generation + 1`。原始事件和迟到成员仍然保留，不通过覆盖或删除制造“正确状态”。

## 6. 服务拓扑抑制

Demo 默认拓扑：

```text
gateway → order → payment → postgres
```

当 Order Timeout 到达时，Correlation Engine 使用递归 CTE 查询最近 `ALERT_TOPOLOGY_WINDOW` 内的活跃上游 Group：

1. 如果 PostgreSQL 根 Group 已存在，则 Order Group 设置 `inhibited_by_group_id`。
2. 根 Group 尚在 group_wait 时，症状 Group 一起等待，不单独创建 Incident。
3. 根 Group 创建 Incident 时，所有受抑制 Group 原子关联同一个 Incident。
4. 根 Group 已有 Incident 时，新症状 Group 直接关联，并产生 `alert.group.correlated`。
5. 根 Group 在建 Incident 前恢复，尚未关联的症状 Group 被释放并重新进入等待。

抑制只影响通知和 Incident 创建，不删除 AlertEvent 或 AlertGroup。

## 7. 并发与事务设计

同一个 Group Key 的并发事件通过：

```sql
pg_advisory_xact_lock(hashtextextended(tenant_id || ':' || group_key, 0))
```

在事务内串行化，再由唯一约束 `(tenant_id, group_key, generation)` 兜底。

Normalized Projector 的原子边界：

```text
Inbox
+ AlertGroup/Member
+ CorrelationDecision
+ AlertEvent(PROJECTED)
+ 可选 RoomEvent/Outbox
```

只有事务提交成功后才提交 Kafka Offset。`group_wait` 到期建 Incident 时，Group、Incident、Room、RoomMember、RoomEvent 和 Outbox 也在同一个事务中完成。

外部调用、LLM 和 Redis 广播均不在数据库事务中。

## 8. 查询 API

房间成员可以查询一个 Incident 的完整关联依据：

```text
GET /api/v1/incidents/{incidentID}/alert-groups
Authorization: Bearer <access-token>
```

返回：

```json
{
  "data": [{
    "group": {
      "id": "uuid",
      "state": "FIRING",
      "service": "order",
      "alert_class": "dependency-timeout",
      "alert_count": 12,
      "incident_id": "uuid",
      "inhibited_by_group_id": "postgres-group-id"
    },
    "members": [],
    "decisions": [{
      "decision_type": "TOPOLOGY_INHIBITED",
      "strategy_version": "deterministic-v1",
      "reason": "an active upstream dependency group within the correlation window explains this symptom"
    }]
  }]
}
```

权限通过 Incident RoomMember 校验，不允许跨租户遍历 Group。

## 9. 指标

Core `/metrics` 新增：

```text
relayops_alert_groups{state="open|firing|resolved|inhibited"}
```

结合阶段 1 指标可以观察：

- AlertEvent 是否卡在 Received/Normalized；
- Group 是否长期 OPEN；
- 风暴中原始事件到 Group 的压缩；
- 被服务拓扑抑制的症状 Group 数量。

## 10. 固定 Dataset 验收

阶段 0 Fixture 已升级为两层标准答案：

```text
expected_group_key
expected_incident_key
```

当前固定数据：

| 指标 | 数量 |
|---|---:|
| 投递 | 230 |
| 唯一 AlertEvent | 220 |
| 旧 fingerprint Incident 基线 | 210 |
| 预期 AlertGroup | 110 |
| 预期 Incident | 70 |
| 旧语义 Incident 放大率 | 3.0x |

这些是固定 Dataset 的语义标准答案，不是生产容量或准确率结论。

自动测试：

```bash
make test-storm
cd services/core
GOCACHE=/tmp/relayops-go-build-cache go test ./internal/correlation ./internal/storage ./internal/alertconsumer
```

测试覆盖：

- 未选中的 Instance Label 不影响 Group Key；
- Cluster Label 会隔离 Group；
- RESOLVED 先到时旧 FIRING 不会重开；
- Decision Hash 稳定；
- 固定 Dataset 生成 110 个确定性 Group Key；
- Consumer 保持 Raw/Normalized 路由和幂等边界。

## 11. 完整环境验收

有 Docker 的环境运行：

```bash
docker compose up --build -d postgres redis redpanda core outbox-relay alert-consumer
```

向 `/internal/v1/alert-events` 回放 Fixture，等待 `ALERT_GROUP_WAIT` 后检查：

```sql
SELECT state,count(*) FROM alert_groups GROUP BY state;

SELECT decision_type,count(*)
FROM correlation_decisions GROUP BY decision_type;

SELECT i.id,count(g.id) AS group_count,sum(g.alert_count) AS alert_count
FROM incidents i JOIN alert_groups g ON g.incident_id=i.id
GROUP BY i.id ORDER BY alert_count DESC;

SELECT child.service_name AS symptom,root.service_name AS inhibited_by,child.incident_id
FROM alert_groups child
JOIN alert_groups root ON root.id=child.inhibited_by_group_id
ORDER BY child.created_at;
```

需要重点验证 PostgreSQL、Payment、Order、Gateway 对应多个 Group，但关联相同 Incident。

## 12. 回退与边界

回退：

- 停止 Alert Consumer 不会丢事件，事件停留在 Outbox/Topic。
- 旧 `/internal/v1/alerts` 在 `ALERT_ASYNC_ENABLED=false` 下继续保持同步兼容。
- Migration 016 是 additive；旧 `alerts` 表未删除。
- Correlation Strategy 可通过版本保留历史解释，不能修改旧 Decision。

当前边界：

- 尚未提供人工 Merge/Unmerge API，只预留 `incident_relations`。
- Service Catalog 只包含演示拓扑，未接 Kubernetes/CMDB 自动同步。
- LLM 不参与自动分组或合并。
- `ACKNOWLEDGED/SILENCED` 状态已进入数据契约，管理 API 留待后续产品阶段。
- 当前机器没有 Docker CLI，因此本阶段完成了代码、固定 Fixture 和全项目测试；真实 Redpanda/PostgreSQL 端到端需要在具备 Docker 的环境执行。
