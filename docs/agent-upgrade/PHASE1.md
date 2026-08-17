# 阶段 1：LangGraph Primary 正式执行

## 目标

阶段 0 冻结了数据契约和评测基线。本阶段把 LangGraph 动态调查图接入 Durable
Worker 的正式执行路径，同时保留 Legacy `InvestigationGraph` 作为离线回归基线。
在线不再同时跑两套图，避免重复查询、重复回调和两套状态互相覆盖。

## 已完成的设计

### 1. 两态配置与兼容迁移

当前配置为：

```text
AGENT_GRAPH_MODE=langgraph   # 正式在线路径
AGENT_GRAPH_MODE=legacy      # 故障回退路径
```

阶段 0 的 `AGENT_DYNAMIC_GRAPH_MODE=off|shadow` 仍可被读取：`off` 和 `shadow`
映射为 `legacy`，`primary` 映射为 `langgraph`。旧变量只用于兼容启动，Shadow
比较不再进入 Worker，而是通过 `evals/shadow.py` 离线执行。

### 2. LangGraph Primary 与 Core 边界

```text
AgentTask/Lease/Fencing/Approval/业务 Checkpoint ── Core PostgreSQL
             │
             └── thread_id = agent_run_id
                    │
                    └── LangGraph StateGraph + SQLite Checkpointer
```

- LangGraph 负责 `triage → specialists → aggregate → gap/replan → diagnose` 的节点编排、重规划和进程内恢复。
- Core 仍是任务、租约、审批、步骤事件和粗粒度业务 Checkpoint 的唯一事实源。
- Primary 通过 Legacy 的受治理 Tool/Skill 执行节点，确保工具白名单、预算、超时、审计和既有 API 契约不变。
- `approval_mode=core` 时，图只输出 `proposed_tool`；Core 根据诊断 StepEvent 创建 RemediationProposal，避免图内 Interrupt 和 Core 审批重复。

### 3. 恢复与幂等

- Worker 重启时以相同 `thread_id` 调用 `run(..., resume_existing=True)`，从最新 LangGraph Checkpoint 继续。
- 动态图的内部 Checkpoint 只保存 Channel 控制状态；`StageState` 作为独立 Artifact 保存证据和诊断。
- Primary 完成后，Core 保存 `graph_mode=langgraph`、`langgraph_checkpoint_id`、终态控制摘要和 `GRAPH_VERSION`。
- Legacy Checkpoint 不能被 LangGraph Primary 静默接管；模式或 Skill Manifest 不匹配时显式失败，交给任务重试/人工处理。

## 验收方式

在仓库根目录执行：

```bash
PYTHONPATH=services/agent .venv/bin/python -m pytest -q services/agent/tests/test_dynamic_graph.py services/agent/tests/test_graph_mode.py services/agent/tests/test_durable_worker.py
cd services/agent && ../../.venv/bin/python -m pytest -q
cd services/agent && ../../.venv/bin/python -m evals.shadow
```

重点验收：

1. Primary `approval_mode=core` 不产生第二套审批 Interrupt，但仍保留 `proposed_tool`。
2. 在 `parallel_specialists` 后模拟 Worker 重启，第二个进程可以从 SQLite Checkpoint 继续，Specialist 轮次仍为 1。
3. Core 端看到的 StepEvent、Diagnosis、RemediationProposal 和旧 API 响应格式不变。
4. `AGENT_GRAPH_MODE=legacy` 可以回退到原固定阶段图；旧环境变量仍能启动。
5. Legacy 与 LangGraph 使用相同 fixture 离线对比，基线报告继续写入 `reports/`，不产生在线副作用。

本次实际结果（2026-08-17）：

| 检查项 | 结果 |
| --- | --- |
| Agent 全量测试 | `70 passed` |
| Validation 根因 / Citation 一致率 | `1.0 / 1.0`（24 cases） |
| Holdout 根因 / Citation 一致率 | `1.0 / 1.0`（6 cases） |
| Validation 平均候选轮次 | `1.4167` |
| Holdout 平均候选轮次 | `1.6667` |
| Validation / Holdout 工具调用 | `92 / 92`、`23 / 23`（Legacy / LangGraph） |

因此示例配置在阶段 1 验收后将默认设为 `langgraph`；仍可用
`AGENT_GRAPH_MODE=legacy` 做回退。报告生成命令不会修改评测答案。

## 本阶段边界

SQLite Checkpointer 仍是单 Worker/本地演示实现，多实例共享 Checkpoint、租约抢占
和更强的跨进程恢复留到阶段 2。阶段 1 也不执行回滚工具；高风险写操作仍必须经过
Core 审批和后续 Executor/Verification 流程。
