# 告警风暴升级阶段 3：公平调度、Fencing 与过载保护

## 1. 本阶段解决的问题

阶段 2 已把告警压缩为 AlertGroup 和 Incident，但多个 Incident 同时调查仍会放大为：

```text
Incident → AgentRun → Specialist → Tool / Model Provider
```

阶段 3 增加四道边界：

```text
创建 AgentRun 前的持久化准入
  → PostgreSQL 严重级别 + 租户公平队列
  → Lease + Fencing Token
  → Agent TaskGroup/Semaphore + Tool Bulkhead/Circuit/Cache/Singleflight
```

PostgreSQL 是任务和并发事实源；Python Semaphore 只保护单个 Agent 进程，二者职责不能互换。

## 2. 准入控制

`CreateAgentRun` 在创建 Run 前持有事务级 Advisory Lock，并统计全局/租户 Active 和 Queue：

- 全局或租户队列达到硬上限：返回 HTTP `429 OVERLOADED` 和 `Retry-After: 5`；
- Active 达 70%：进入 `DEGRADED`；
- Active 达 90%：进入 `CRITICAL`，拒绝新的 SEV3/SEV4；
- 每次决定写入 `agent_admission_decisions`，拒绝也有审计事实。

默认配置是安全起点，不是容量结论：

```text
AGENT_GLOBAL_ACTIVE_RUNS=100
AGENT_TENANT_ACTIVE_RUNS=20
AGENT_GLOBAL_QUEUE_CAPACITY=500
AGENT_TENANT_QUEUE_CAPACITY=100
AGENT_PRIORITY_AGING_INTERVAL=30s
```

## 3. 严重级别与租户公平

初始优先级为 SEV1=10、SEV2=20、SEV3=30、SEV4=40，数值越小越优先。领取时使用：

```text
effective_priority = base_priority - floor(queue_age / aging_interval)
```

SEV1 通常先执行，但等待足够久的普通任务会逐渐追平，避免永久饥饿。调度先为每个租户选一个队首任务，再比较有效优先级和 `virtual_runtime`。成功领取后执行：

```text
tenant.virtual_runtime += 1 / tenant.weight
```

热点租户不能一次占满候选位置，`AGENT_TENANT_ACTIVE_RUNS` 再提供硬隔离。租户权重保存在 `agent_scheduler_tenants`，调整权重不改变任务事实。

## 4. Lease 与 Fencing Token

每次领取或过期重领都会原子执行：

```text
attempt += 1
fencing_token += 1
lease_owner = worker_id
lease_until = now + lease
```

Heartbeat、Checkpoint、Agent Step、Complete 和 Fail 必须同时匹配 `task_id + worker_id + fencing_token + unexpired lease`。旧 Worker 即使晚到，也无法覆盖新 Worker 的结果。心跳失败时 Agent Worker 立即取消执行协程，减少无效 Tool/LLM 消耗；达到最大尝试次数的过期任务转为 `DEAD`。

## 5. 有界 Agent 并发与确定性降级

调查阶段不再使用无界 `asyncio.gather`：

- `TaskGroup` 管理 Specialist 生命周期；
- `AGENT_SPECIALIST_CONCURRENCY` 限制一次调查的并行 Specialist；
- `AGENT_PROVIDER_CONCURRENCY` 为 Reasoner/Provider 建立独立 Bulkhead；
- 父级 Deadline 和取消继续向下传播。

| 状态 | 执行内容 |
|---|---|
| NORMAL | Metrics、Logs、Deploy、Runbook |
| DEGRADED | 跳过可选 Runbook |
| CRITICAL | 只保留 Metrics 和 Logs 快速分诊 |

被跳过的证据通过 Required Evidence 和 Partial Diagnosis 显式暴露，不伪装成完整诊断。

## 6. Tool Gateway 保护

`ResilientToolExecutor` 位于 Harness 与只读 GovernedTools 之间：

- Bulkhead：每类工具并发有界，舱满快速失败；
- Timeout：使用 ToolSpec 与父级 Deadline 的较小值；
- Retry Budget：Harness 仅重试明确的 TEMPORARY 只读错误；
- Circuit Breaker：连续失败后快速拒绝，恢复窗口结束后再探测；
- Short Cache：相同只读请求短时间复用结果；
- Singleflight：并发相同查询只访问一次下游。

写操作不进入该自动重试链路，仍由 Core Approval、Executor 和对账处理。

```text
AGENT_SPECIALIST_CONCURRENCY=4
AGENT_PROVIDER_CONCURRENCY=8
AGENT_TOOL_CONCURRENCY=8
AGENT_TOOL_CIRCUIT_FAILURES=3
AGENT_TOOL_CIRCUIT_RECOVERY=5
AGENT_TOOL_CACHE_TTL=2
AGENT_TOOL_CACHE_ENTRIES=1024
```

## 7. 可观测性

Core `/metrics` 新增：

```text
relayops_agent_scheduler{state="leased|degraded|critical"}
relayops_agent_queue_wait_seconds
relayops_agent_admission_decisions_total{decision="admitted|rejected"}
```

Agent `/metrics` 记录 Tool cache hit、singleflight shared、bulkhead reject、circuit opened/open_reject，以及既有 Tool/Stage 延迟。标签只使用有限状态，不放 tenant_id、incident_id 或工具参数。

## 8. 自动验收

```bash
cd services/core
GOCACHE=/tmp/relayops-go-build-cache go test ./internal/scheduler ./internal/storage
go vet ./...

cd ../agent
../../.venv/bin/pytest -q
```

测试覆盖：CRITICAL 保留 SEV1 并拒绝 SEV3、租户队列硬上限、Aging 防饥饿、三租户 300 次派发均分的热点租户参考模型、Singleflight/Cache、Circuit、心跳丢失取消执行，以及 Fencing HTTP 契约。参考模型用于冻结 SQL 调度的预期语义，不冒充真实数据库吞吐压测。

## 9. 有 Docker 时的完整验收

启动 PostgreSQL、Core 和两个 Agent Worker，批量创建多个租户的 SEV1/SEV3 任务，检查：

```sql
SELECT tenant_id,status,count(*) FROM agent_tasks GROUP BY tenant_id,status;
SELECT tenant_id,weight,virtual_runtime,last_dispatched_at FROM agent_scheduler_tenants;
SELECT decision,overload_level,count(*) FROM agent_admission_decisions GROUP BY decision,overload_level;
SELECT id,lease_owner,fencing_token,attempt FROM agent_tasks ORDER BY updated_at DESC;
```

停止一个已领取任务的 Worker，等待第二个 Worker 重领；用旧 token 回调 Heartbeat、Step 或 Complete 应得到 `409 CONFLICT`。

## 10. 当前边界

- 当前机器没有 Docker CLI，因此没有伪造 PostgreSQL 多 Worker 压测数字；已完成策略测试和全仓测试。
- Advisory Lock 保证 Claim 的全局上限严格一致；规模继续扩大后可按调度分片降低串行开销。
- Tenant Weight 目前由数据库维护，尚未提供管理 UI/API。
- Circuit/Cache 是 Agent 实例本地保护；跨实例共享可后续引入 Redis，但不能把 Redis 当任务事实源。
- Provider 已有并发 Bulkhead；供应商专属熔断和成本配额需要结合真实 Provider 指标继续细化。
