# ADR-005：Redpanda 事件平面与 PostgreSQL 控制平面

## 状态

已接受。

## 背景

RelayOps 已有 PostgreSQL、Transactional Outbox、Redpanda/Kafka Consumer Group 和 Inbox 投影。告警升级需要削峰、回放和横向消费，但 Incident、权限、审批和执行又需要事务与可查询的当前状态。

## 决策

- PostgreSQL 是 Incident、AlertGroup、RoomEvent、AgentTask、Approval 和 Execution 的业务事实来源。
- Redpanda 是事件传输、削峰、广播、回放和 Worker 唤醒平面，不是可变业务状态的唯一真相。
- 数据库事务通过 Outbox 记录待发布事件；Consumer 通过 Inbox 实现 at-least-once 下的业务幂等。
- Consumer 只有在业务事务成功或消息已可靠转入 Retry/DLQ 后才提交 Offset。
- Topic 只保证分区内顺序。需要顺序的事件按稳定业务 Key 分区，不宣称跨分区全局有序。

## 规划 Topic 与 Key

```text
alerts.raw.v1            key=tenant_id+source
alerts.normalized.v1     key=tenant_id+group_key
alert-groups.changed.v1  key=tenant_id+group_id
agent-tasks.ready.v1     key=tenant_id+agent_run_id
trace.events.v1          key=tenant_id+incident_id
```

阶段 0 只冻结命名和边界，不创建 Topic 或 Consumer。

## 失败语义

- Broker 不可用：业务事务可提交，Outbox 积压并在恢复后重试。
- Consumer 在提交 Offset 前退出：消息可能重放，Inbox 和唯一约束吸收重复。
- 投影失败：有限重试后进入 DLQ，不能无限阻塞整个消费链路。
- Redis 或 WebSocket 广播失败：不回滚已提交 RoomEvent，客户端通过 `room_seq` 补拉。

## 备选方案

### 数据库和 Kafka 双写

存在一边成功、一边失败的窗口，否决，继续使用 Transactional Outbox。

### Kafka 作为唯一任务和 Incident 状态源

事件日志适合回放，但权限查询、审批事务、租约竞争和当前状态读取会显著复杂化，否决。

### 所有异步任务只轮询 PostgreSQL

语义简单但突发流量下唤醒延迟和无效轮询更高。保留 PostgreSQL Task 为真相，同时允许 Redpanda 发送唤醒事件。

## 影响

- 系统承诺 at-least-once + 幂等，不承诺端到端 exactly-once。
- Consumer 扩容受 Topic 分区数和热点 Key 限制。
- 容量报告必须同时观察 Outbox 积压、Consumer Lag、Inbox 重复和数据库池等待。
