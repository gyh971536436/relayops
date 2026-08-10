# Backend Upgrade Phase 7：连接池与水平扩展

## 交付结果

Phase 7 将数据库、Redis、HTTP 调用和 WebSocket 广播从固定单实例配置升级为可配置、可观测、可水平扩展的运行模型。

## 连接管理

- PostgreSQL：配置最大/最小连接、连接建立超时、最大生命周期、最大空闲时间和健康检查周期。
- Redis：配置 PoolSize、MinIdleConns、PoolTimeout 和读写超时。
- Go HTTP：Core→Executor、Core→Agent、Executor→目标服务共用带 Keep-Alive 的 Transport。
- Python HTTP：Observability Source 复用一个 AsyncClient，限制最大连接和空闲连接。
- `/metrics` 暴露数据库池 acquired、idle、total、max、empty acquire 和 canceled acquire。

## 多实例设计

Core 实例的本地 Hub 负责有界队列和慢客户端隔离；Redis Pub/Sub 负责跨实例低延迟广播：

```text
core-1 local Hub → Redis channel → core-2 local Hub
```

消息包含实例 Origin，接收方不会再次发布，避免广播环。Redis Pub/Sub 不是事实源；掉线后的 WebSocket 客户端继续使用 PostgreSQL `room_seq` 游标补拉，因此允许 Pub/Sub 偶发丢消息。

Execution Worker 已从 Core 进程拆出，可独立扩容。每个实例拥有唯一 Worker ID，通过 Lease 和条件更新竞争任务。

## 索引策略

迁移 `012_phase7_scaling.sql` 增加：

- 用户反向查询 Room 的索引。
- Agent Run 查询 ToolCall 的索引。
- `UNKNOWN_OUTCOME` Reconciliation 部分索引。
- Execution Attempt 审计索引。
- Dead Outbox 运维查询索引。

事件查询继续使用 `(room_id, room_seq)` 游标索引，不使用大 OFFSET。可用 `scripts/explain-phase7.sql` 检查关键访问路径。

## 验收

```bash
cd services/core
GOCACHE=/tmp/relayops-core go test ./...
GOCACHE=/tmp/relayops-core go vet ./...

cd ../../apps/web
npm run lint
npm run build
```

多实例验证时启动两个 Core，分别设置不同 `INSTANCE_ID`、共享同一个 Redis Channel。连接到 core-2 的 WebSocket 客户端应能收到 core-1 创建的 RoomEvent；断开后仍能通过 `after_seq` 补齐事件。
