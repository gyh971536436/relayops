# ADR-001：Phase 1 边界

## 决策

Phase 1 使用 Go 模块化单体承载认证、Incident、Room、消息和 WebSocket；PostgreSQL 是事实来源，Redis 只保存可重建的 Presence。前端使用 React/Vinext。Phase 1 当时只准备 Redpanda 基础设施；后续由 Phase 8 接入 Outbox Producer、Consumer Group 和读模型投影。

## 原因

先证明实时协作、消息幂等和断线补拉，再在 Phase 2 引入 Outbox/Kafka。若第一阶段直接双写数据库和 Kafka，会同时调试业务正确性、消息语义和基础设施，难以定位问题。

## 不变量

- 同一用户的 `client_message_id` 只生成一个事件。
- 同一房间 `room_seq` 唯一且递增。
- PostgreSQL 中的 RoomEvent 是最终事实；WebSocket 只是低延迟投影。
- 客户端发现序号缺口或重连时，通过游标 API 补齐。
- Redis 丢失不会造成历史消息丢失。
