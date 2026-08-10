# Phase 6：Durable Agent Runtime

## 已实现

- Core 在创建 AgentRun 的同一事务中创建 `agent_tasks`。
- Python Agent 作为 Worker，通过内部 API Claim、Heartbeat、Checkpoint、Complete 和 Fail。
- PostgreSQL 使用 `FOR UPDATE SKIP LOCKED`、`lease_owner` 和 `lease_until` 管理任务租约。
- 调查按 `PLAN → INVESTIGATE → AGGREGATE → DIAGNOSE → COMPLETE` 保存阶段 Checkpoint。
- Checkpoint 保存规范化状态 SHA-256；同一 Stage 重放相同状态幂等，不同状态返回冲突。
- Worker 崩溃后租约过期，其他 Worker 可从最新 Checkpoint 继续。
- 每个 AgentTask 拥有独立 Deadline；Verification 不复用已过期的调查 Deadline。
- 回调在 Worker 模式下为严格投递；失败不会提交 Checkpoint，重试依赖 Core 的 `(run_id, step_key)` 去重。
- 用户可取消仍处于 PENDING/RUNNING 的 AgentRun。
- 工具执行成功后创建持久 VERIFICATION Task，不再依赖 FastAPI `BackgroundTask` 主链路。
- 原有 `/api/v1/runs` 和 `/api/v1/verifications` 保留用于兼容及独立测试。

## Worker API

```text
POST /internal/v1/agent-tasks/claim
POST /internal/v1/agent-tasks/{taskID}/heartbeat
POST /internal/v1/agent-tasks/{taskID}/checkpoints
POST /internal/v1/agent-tasks/{taskID}/complete
POST /internal/v1/agent-tasks/{taskID}/fail
POST /api/v1/agent-runs/{runID}/cancel
```

## 配置

```text
AGENT_WORKER_ENABLED=true
CORE_INTERNAL_BASE_URL=http://core:8080
AGENT_INTERNAL_TOKEN=...
```

## 本地测试

```bash
cd services/core
GOCACHE=/tmp/relayops-core-cache go test ./...
GOCACHE=/tmp/relayops-core-cache go vet ./...

cd ../agent
../../.venv/bin/pytest -q
```

## 故障验收

完整 Compose 环境中启动调查，在 Agent 执行过程中停止并重启 `agent` 容器。租约过期后任务应被重新领取；`agent_checkpoints` 保留，`agent_steps` 不产生重复逻辑步骤，最终 Run 到达 WAITING_APPROVAL 或终态。

## 当前边界

- Checkpoint 粒度是业务阶段；`INVESTIGATE` 内部四个只读分支发生进程崩溃时会整体重跑。
- 当前没有 Skill Router、ToolSpec、动态 Tool Calling 或 MCP，这些属于后续 Phase。
- 当前没有真实 PostgreSQL/Kafka 自动集成环境时，租约 SQL 的完整故障验收需要在 Docker 可用后执行。
