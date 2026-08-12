# Phase 1：实时协作底座

## 已实现

### Go Core

- 短期 JWT Access Token、可撤销且只存哈希的 Refresh Token。
- Incident 创建、查询和带版本检查的状态机转换。
- RoomEvent 事件日志、`client_message_id` 幂等和 `room_seq` 游标。
- WebSocket 单写循环、有界发送队列、心跳和慢消费者淘汰。
- Redis Presence TTL；历史事实保存在 PostgreSQL，不依赖 Redis 持久性。
- 优雅关闭、健康检查、结构化日志、CORS 和请求 ID。

### Web

- 本地演示登录、Incident 列表与创建。
- 实时事件时间线、消息发送、状态转换。
- WebSocket 指数退避重连、事件去重与按序合并。
- 明确展示 Agent 尚未接入，不使用假数据冒充诊断结果。

### 基础设施

- PostgreSQL/pgvector、Redis、Redpanda 的 Compose 配置。
- 数据库 Migration 和可重复执行的 Demo User/Incident Seed。
- Go 单元测试、前端构建测试、API 验收脚本和 WebSocket 连接压测工具。

## 设计重点

### 存储与投递分离

PostgreSQL RoomEvent 是最终事实，WebSocket 只是低延迟投影。客户端重连或发现序号缺口时，通过 `after_seq` 补拉。因此慢客户端不需要无限服务端队列。

### 幂等先于序号分配

消息事务先锁 Room，再检查 `(actor_id, client_message_id)`；只有新消息才增加 `last_seq`。重试不会生成重复事件，也不会无意义消耗序号。

### 有状态连接不承载业务事实

Presence 可以从连接重建，Redis 丢失不会丢历史消息。连接使用 Epoch 记录为下一阶段的多 Gateway fencing 预留契约。

## 当前边界

- Phase 1 只有一个 Core/Gateway 实例；跨实例广播将在 Phase 2 通过 Kafka 完成。
- Phase 1 当时 Redpanda 只准备了基础设施；后续 Phase 8 已接入 Outbox Producer、Consumer Group、Inbox 投影和 Retry/DLQ。
- Agent、RAG、审批和故障演示属于 Phase 3/4。
- 当前机器没有 Docker CLI，因此本次已验证 Go 单测与前端构建，Compose 联调需在 Docker Desktop 可用后执行。
