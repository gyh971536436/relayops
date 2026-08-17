# 阶段 2：共享 PostgreSQL LangGraph Checkpointer

## 目标

阶段 1 的 SQLite Checkpointer 只能保证单个 Agent Worker 的本地恢复。本阶段将
LangGraph 内部状态迁移到共享 PostgreSQL，使多个健康 Worker 可以用同一个
`thread_id=agent_run_id` 恢复，同时不改变 Core 的业务事实边界。

## 实现结果

### 1. 独立 PostgreSQL schema

`PostgresCheckpointSaver` 使用独立的 `langgraph` schema，包含：

- `graph_checkpoints`：节点快照、父子关系、Graph Version 和创建时间；
- `graph_blobs`：Channel 版本化值；
- `graph_writes`：中断时的 pending writes；
- `graph_artifacts`：独立保存 `StageState`，不把证据正文塞入 Graph Channel。

它不读取 Core 的 AgentTask、Lease、Approval、Execution 表，也不代替 Core 的
Fencing Token。Worker 是否有权继续执行，仍由 Core Lease 和内部回调决定。

### 2. 连接池与故障边界

连接池参数全部使用 `LANGGRAPH_*` 前缀，和 Core 数据库池分开：

```text
LANGGRAPH_DB_MIN_CONNS
LANGGRAPH_DB_MAX_CONNS
LANGGRAPH_DB_ACQUIRE_TIMEOUT
LANGGRAPH_DB_STATEMENT_TIMEOUT_MS
LANGGRAPH_DB_MAX_IDLE
LANGGRAPH_DB_MAX_LIFETIME
```

Worker 启动时执行幂等 setup，并通过 readiness probe 检查 Checkpointer。连接池耗尽
会在获取超时后抛出 `CheckpointPoolTimeout`，而不是永久等待；数据库错误会被记录到
低基数指标 `checkpoint_pool`，由 Worker 按原有可重试失败路径交给 Core。

### 3. 恢复与清理

- 两个 Worker 可以连接同一个 PostgreSQL schema；相同 `thread_id` 查询最新快照。
- Worker A 失联后，Worker B 由 Core 重新 Claim 任务，再调用 LangGraph `resume_existing=True`。
- 旧 Worker 的 Step、Checkpoint 和 Complete 仍必须经过 Core Fencing 校验；PostgreSQL Saver 本身不绕过业务权限。
- `cleanup_terminated(thread_ids, retention=...)` 只接受 Core 已确认终止的 thread，且只清理超过保留期的 checkpoint；该方法应由低峰后台任务调用，不在调查热路径同步删除。
- SQLite 仍可通过 `LANGGRAPH_CHECKPOINT_BACKEND=sqlite` 显式启用，默认和 Compose 使用 PostgreSQL。

## 配置示例

```bash
LANGGRAPH_CHECKPOINT_BACKEND=postgres
LANGGRAPH_POSTGRES_DSN=postgres://relayops:relayops@localhost:5432/relayops?sslmode=disable
LANGGRAPH_POSTGRES_SCHEMA=langgraph
LANGGRAPH_DB_MAX_CONNS=8
LANGGRAPH_DB_ACQUIRE_TIMEOUT=2
LANGGRAPH_DB_STATEMENT_TIMEOUT_MS=5000
```

本地快速单元测试：

```bash
LANGGRAPH_CHECKPOINT_BACKEND=sqlite \
  PYTHONPATH=services/agent .venv/bin/python -m pytest -q services/agent/tests/test_dynamic_graph.py
```

使用真实 PostgreSQL 验证多 Worker：

```bash
docker compose up -d postgres
LANGGRAPH_CHECKPOINT_BACKEND=postgres \
  LANGGRAPH_POSTGRES_DSN=postgres://relayops:relayops@localhost:5432/relayops?sslmode=disable \
  PYTHONPATH=services/agent .venv/bin/python -m pytest -q services/agent/tests/test_postgres_checkpoint.py
```

仓库中的 `test_postgres_checkpoint.py` 默认使用连接池测试替身，验证 setup 幂等、
超时快速失败、健康检查和 schema 校验；部署验收还应在 PostgreSQL 实例上运行
两 Worker 恢复场景。

## 本次验收

- Agent 全量测试：`73 passed`；
- Core Go 测试：`go test ./...` 全部通过；
- Checkpointer 单元测试：`3 passed`；
- SQLite 动态图恢复、Primary、Legacy 回退和阶段 1 离线对比行为保持不变。

## 本阶段边界

本阶段不修改诊断算法、专家数量、RAG 和 Executor，也不让 LangGraph 直接拥有
Lease/Fencing。PostgreSQL Saver 只负责内部图状态；Core 业务 Checkpoint 仍保存
`GRAPH_VERSION`、thread 引用、最后业务阶段和 Skill Manifest 信息。
