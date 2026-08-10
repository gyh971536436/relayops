# 健康监测与心跳设计

## 设计目标

RelayOps 将“进程是否还活着”和“服务是否还能工作”分开处理：

- `liveness` 只判断 HTTP 进程，没有数据库副作用，避免依赖故障导致重启风暴。
- `readiness` 检查 PostgreSQL 和 Redis，失败时让实例暂时退出流量池。
- 长驻 Worker 通过 PostgreSQL 写入心跳，其他进程可以识别“进程存在但任务不再推进”。

## 已实现

Core 提供 `/health/live` 与 `/health/ready`。Compose 的 Core 探针调用 readiness；PostgreSQL、Redis、Redpanda 也有各自的容器探针。

`execution-worker` 和 `outbox-relay` 每轮工作持续更新 `service_heartbeats`。探针查询最近 30 秒内是否存在 `RUNNING` 实例：

```text
worker 进程停止 / DB 连接异常
        ↓
心跳超过 HEARTBEAT_STALE_AFTER
        ↓
容器 healthcheck 失败
        ↓
编排系统摘除或重启实例，监控触发告警
```

停止时 Worker 会写入 `STOPPING`，避免把主动下线误判为健康。

## 为什么心跳放 PostgreSQL

心跳需要被其他实例读取，不能只放在本地文件或进程内存；项目的任务状态和租约本来就由 PostgreSQL 管理，因此复用同一一致性边界，避免额外引入协调组件。Redis 仍用于实时广播和 Presence，不承担 Worker 存活事实。

## 验收

启动 Compose 后访问 `http://localhost:8080/health/ready`，应返回数据库和 Redis 均为 `ok`。执行 Worker 正常运行时，`/app/execution-worker healthcheck` 返回 0；停止 Worker 并等待超过 `HEARTBEAT_STALE_AFTER` 后，探针应失败。Outbox Relay 使用相同策略。

生产环境还应将探针结果接入 Prometheus/告警，并监控任务积压、最老任务等待时间和死信数量，避免只监控进程存活。
