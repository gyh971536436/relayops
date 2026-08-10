# RelayOps Core

## 模块

- `internal/domain`：Incident 状态机和输入不变量，不依赖数据库/HTTP。
- `internal/auth`：JWT、密码校验、Refresh Token 轮换，通过 Repository 接口隔离存储。
- `internal/storage`：pgx 连接池、Migration、Incident/RoomEvent 事务。
- `internal/realtime`：WebSocket Hub、有界发送队列和 Redis Presence。
- `internal/httpapi`：API、鉴权中间件、错误契约和 WebSocket 协议适配。
- `cmd/server`：依赖装配、Seed、健康检查和优雅关闭。
- `cmd/wsload`：可重复的长连接基础压测工具。

## API

```text
POST  /api/v1/auth/login
POST  /api/v1/auth/refresh
GET   /api/v1/me
GET   /api/v1/incidents
POST  /api/v1/incidents
GET   /api/v1/incidents/{id}
PATCH /api/v1/incidents/{id}/status
GET   /api/v1/incidents/{id}/events?after_seq=N&limit=100
POST  /api/v1/incidents/{id}/messages
POST  /api/v1/incidents/{id}/agent-runs
POST  /api/v1/agent-runs/{id}/cancel
GET   /ws?token=...&room_id=...&after_seq=N

POST  /internal/v1/alerts
POST  /internal/v1/agent-tasks/claim
POST  /internal/v1/agent-tasks/{id}/heartbeat
POST  /internal/v1/agent-tasks/{id}/checkpoints
POST  /internal/v1/agent-tasks/{id}/complete
POST  /internal/v1/agent-tasks/{id}/fail
```

## 关键事务

发送消息时锁定 Room 行，在锁内检查幂等键，再增加序号并插入 RoomEvent。这样并发请求不会生成重复序号，客户端重试也不会产生重复事件。

Phase 2 会在同一事务中增加 Outbox，当前 Repository/API 契约不需要改变。
