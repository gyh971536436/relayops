# ADR-006：Core Durable Task 与 Agent Graph Checkpoint 权限边界

## 状态

已接受并于阶段 4～2 逐步落地。阶段 1 起 LangGraph 为正式调查主路径，Legacy 只作离线回归。

## 背景

RelayOps 已使用 Core/PostgreSQL 持久化 AgentRun、AgentTask、Lease 和阶段 Checkpoint。未来动态调查需要节点分支、循环和人工 Interrupt。如果两套运行时同时保存全部业务状态，会产生恢复冲突和“双重真相”。

## 决策

### Core/PostgreSQL 负责

- AgentRun 和 Durable Task 生命周期；
- Worker Claim、Lease、Heartbeat、Fencing 和取消；
- 粗粒度业务阶段及 Graph Checkpoint 引用；
- Incident、RoomEvent、Approval、Execution 和 Verification；
- 最终完成、失败、超时和审计结果。

### Agent Graph Checkpointer 负责

- 一次 AgentRun 内的节点状态、分支结果和有界循环位置；
- Specialist 子图的可恢复进度；
- Interrupt 所需的内部状态；
- 使用稳定 `thread_id=agent_run_id` 恢复同一次调查。

阶段 2 默认使用独立 `langgraph` schema 的 PostgreSQL Saver，并通过独立 `graph_artifacts` 表隔离 Evidence/Context 与轻量控制状态。连接池有独立的最大连接数、获取超时、statement timeout、空闲回收和健康探针；setup 使用幂等 DDL，允许多个 Worker 并发启动。SQLite 仅通过 `LANGGRAPH_CHECKPOINT_BACKEND=sqlite` 显式启用，用于快速单元测试和无数据库演示。

### Evidence 与 Context 负责

- Evidence Ledger 保存不可变原始证据、哈希、引用和冲突。
- Context Snapshot 是可压缩、可丢弃、可由 Ledger 重建的模型视图。
- Graph State 只保存 ID 和必要结构化状态，不保存大段原始日志。

## 恢复规则

- Core Lease 是 Worker 是否有权继续执行的最终凭证。
- Agent 每次恢复先校验 Task 状态、Lease/Fencing Token 和取消信号，再加载 Graph Checkpoint。
- Graph 节点完成不能直接推进 Incident；必须通过 Core 内部 API 提交受版本约束的结果。
- Approval Interrupt 只暂停图；真正的批准、拒绝和 RBAC 判断由 Core 完成。

## 备选方案

### 全部迁移到 LangGraph

会把业务任务、权限和执行状态耦合到 Python Agent Runtime，否决。

### 同时引入 Temporal

Temporal 很适合 Durable Workflow，但当前再引入会形成 Core Task、Temporal、LangGraph 三层调度。除非未来明确替换 Core Task，否则不引入。

### 继续只用固定阶段 Checkpoint

对固定 DAG 足够，但无法精确恢复动态分支和 Interrupt。阶段 1 由 LangGraph Primary 负责动态内部状态，Core 仍负责业务阶段；阶段 2 再把内部 Checkpoint 从 SQLite 迁移到共享 PostgreSQL。

## 影响

- Legacy Graph 必须保留为离线回归基线，不能删除。
- Graph Checkpoint 不是业务审计记录；关键结论仍需进入 Core Trace/RoomEvent。
- 任意执行路径都不能绕过现有 Tool Policy、Evidence Ledger、Approval 和 Executor。
