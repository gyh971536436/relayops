# 告警风暴升级阶段 4：LangGraph 动态调查与 Shadow 验证（历史记录）

> 本文记录阶段 4 的候选验证方案。阶段 1 已将在线 Worker 收敛到
> `AGENT_GRAPH_MODE=legacy|langgraph`，当前状态以 `docs/agent-upgrade/PHASE1.md`
> 和 `docs/adr/008-langgraph-primary-runtime.md` 为准。

## 1. 为什么不能直接替换旧图

旧调查图已经具备 Tool Policy、Evidence Ledger、上下文压缩、Fencing 和固定评测集。阶段 4 如果直接切换，会同时改变编排、恢复和诊断语义，出问题时无法判断是模型、工具还是状态机造成。

因此默认配置为：

```text
旧 InvestigationGraph → 正式 Timeline / Diagnosis
新 DynamicInvestigationGraph → Shadow Diagnosis / Comparison / Trace
```

阶段 4 当时使用 `AGENT_DYNAMIC_GRAPH_MODE=off|shadow` 做回退和影子验证；阶段 1
将在线配置迁移为 `AGENT_GRAPH_MODE=legacy|langgraph`，Shadow 保留为离线 replay。

## 2. 双层状态所有权

```text
Core / PostgreSQL
  AgentRun、AgentTask、Lease、Fencing、粗粒度 Stage
  Incident、RoomEvent、Approval、Execution、Verification

LangGraph Checkpointer
  investigation 内部节点、分支、循环、Interrupt、pending writes

Evidence / Artifact Store
  Evidence Ledger、Context Snapshot、Diagnosis 等可重建调查产物
```

LangGraph 不更新 Incident 表，也不判断用户是否有审批权限。Core Checkpoint 只保存 `dynamic_graph_ref` 和 Shadow Report；稳定 `thread_id` 永远等于 `agent_run_id`。

## 3. 动态图

```text
TRIAGE
  → GENERATE_HYPOTHESES
  → PLAN_EVIDENCE
  → PARALLEL_SPECIALISTS
  → AGGREGATE
  → GAP_ANALYSIS
      ├─ 缺证据且预算允许 → REPLAN → PARALLEL_SPECIALISTS
      ├─ 有冲突 → RESOLVE_CONFLICT → ABSTAIN
      └─ 信息充分或预算停止 → DIAGNOSE
  → PROPOSE_ACTION
      ├─ Shadow/只读 → COMPLETE
      └─ Primary 写建议 → APPROVAL_GATE / INTERRUPT
```

Metrics、Logs、Deploy、Runbook 仍然通过已有 Harness 和 GovernedTools；动态图没有绕过 Allow-list、Deadline、Tool Budget、审计、Bulkhead 或熔断。

## 4. Typed State 和 Artifact 隔离

`DynamicState` 只保存：

- Thread/Node/Mode；
- Skill ID、Hypothesis、Plan；
- Evidence ID、Conflict ID、Missing Evidence；
- Round、Tool Calls、Token、Deadline；
- Gap Analysis、Diagnosis 结构化字段和 Approval 状态。

原始 Evidence/Context 不进入 Graph Channel，而是写入独立 `graph_artifacts`。这避免每个节点复制完整日志，也让控制状态可以快速序列化和比较。

## 5. 四重停止条件

Gap Analysis 只有同时满足以下条件才允许 Replan：

```text
round < AGENT_MAX_INVESTIGATION_ROUNDS
tool_calls_used < max_tool_calls
token_usage < token_budget
now < deadline
```

默认最多 3 轮。达到任一边界后停止循环；缺少必需证据时 Diagnosis 置信度上限为 0.5。存在未解决冲突时进入 `ABSTAIN`，置信度上限为 0.4，并同时保留冲突双方 Evidence ID。

## 6. 持久 Checkpointer

项目实现了 `SQLiteCheckpointSaver`：

- 使用 LangGraph 官方 `BaseCheckpointSaver` typed serializer，不使用 pickle；
- WAL + NORMAL synchronous；
- 保存 Checkpoint、Channel Blob、Pending Write 和 Parent Checkpoint；
- Artifact 使用独立表；
- 容器挂载 `agent-data:/data`；
- 重新创建 Python 进程和 Graph 对象后，可以从节点边界或 Interrupt 恢复。

```text
LANGGRAPH_CHECKPOINT_DB=/data/langgraph.sqlite3
thread_id=agent_run_id
checkpoint_ns=""
```

SQLite 适合当前单 Agent 演示和 Shadow。正式扩展到多个 Agent 实例前，应替换为共享 PostgreSQL Checkpointer，或对 thread 做稳定分片；不能把本地文件描述成多实例共享状态。

## 7. Approval Interrupt

动态图的 `approval_gate` 使用 LangGraph `interrupt()`，Checkpoint 保存提案和下一节点。恢复时必须使用：

```python
Command(resume={"approved": True, "approval_id": "..."})
```

测试已经证明 Interrupt 后关闭 Saver、重新创建进程对象仍能恢复。真实审批的 RBAC、版本检查和 Execution 仍由 Core 完成。由于当前处于 Shadow，Durable Worker 不会让 Shadow 图阻塞正式任务；Primary 推广时需要把 Core Approval 结果转换成 Resume Command。

## 8. Shadow 对比

每次正式 Diagnosis 后，Shadow 图记录：

```text
same_root_cause
same_citations
confidence_delta
candidate_rounds
candidate_terminal_state
checkpoint_id
```

结果进入 Core Trace 和粗粒度 Checkpoint，不进入用户可见正式诊断。

固定 30 Case Dataset 的本次实测：

| Split | Case | 根因一致率 | 引用一致率 | 平均轮数 | 平均置信度差 |
|---|---:|---:|---:|---:|---:|
| validation | 24 | 100% | 100% | 1.4167 | -0.0075 |
| holdout | 6 | 100% | 100% | 1.6667 | -0.0150 |

Shadow 没有读取 Holdout 标准答案；只比较旧图和候选图的输出。报告：

- `services/agent/evals/reports/shadow-phase4-validation.json`
- `services/agent/evals/reports/shadow-phase4-holdout.json`

这些结果只能说明当前确定性 Fixture 上与旧图一致，不能证明真实生产准确率。

## 9. 配置与回退

```text
AGENT_DYNAMIC_GRAPH_MODE=shadow
AGENT_MAX_INVESTIGATION_ROUNDS=3
LANGGRAPH_CHECKPOINT_DB=/data/langgraph.sqlite3
```

回退只需要设置：

```text
AGENT_DYNAMIC_GRAPH_MODE=off
```

旧 Graph、旧 Core Stage Checkpoint、Evidence Ledger 和正式 Diagnosis 全部保留，没有双写 Incident。

## 10. 验收

```bash
cd services/agent
../../.venv/bin/pytest -q tests/test_dynamic_graph.py
../../.venv/bin/pytest -q

cd ../..
make agent-shadow-eval
make test
```

自动测试覆盖：

- Dynamic State 不包含 Evidence Content；
- Diagnosis 引用都存在于 Ledger；
- 节点中断后更换 Saver/Graph 对象继续运行，Specialist 不重复；
- 缺证据最多运行配置轮数且不超过 Tool Budget；
- 冲突不被覆盖，系统 Abstain；
- Approval Interrupt 跨进程恢复；
- Validation/Holdout Shadow Report 不读取 Case 标准答案。

## 11. 当前边界

- 正式输出仍由旧 Graph 产生，这是 Shadow 策略而不是“未接入”。
- SQLite 不是多 Agent 实例共享 Checkpointer；阶段 6 多实例压测前应升级共享 Saver。
- 动态 Hypothesis 和 Gap Analysis 当前是确定性结构化规则，后续可以接模型，但输出必须继续通过 Schema 和预算校验。
- Primary Approval Resume 尚未接入 Core 的审批事件唤醒；当前已完成持久 Interrupt 原语和恢复测试，不能宣称已替代现有 Core Approval/Executor 闭环。
