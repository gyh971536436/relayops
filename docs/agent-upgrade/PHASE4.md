# 阶段 4：Plan-and-Execute、有界重规划与 Abstain

## 本阶段目标

在阶段 3 的 Supervisor/Specialist 基础上，把动态调查收敛为确定性的
`PLAN → PARALLEL_SPECIALISTS → AGGREGATE → GAP_ANALYSIS → REPLAN/DIAGNOSE`
状态机。Agent 可以补查缺失证据，但不能进入无界 ReAct 或自由讨论。

## 实现结果

### 1. Gap Analyzer

新增 `services/agent/app/gap.py`，Gap Analyzer 只接收以下公开输入：

- Skill 的 required evidence 与当前 Evidence Ledger 已有类型；
- 上一轮缺口集合、当前冲突 ID 和新增 Evidence 数量；
- 当前轮次、最大轮次、Tool/Token/Deadline 预算；
- 缺口对应且尚未调用的 Specialist。

它使用固定规则返回 `GapAnalysis`：

| 条件 | 结果 |
| --- | --- |
| required evidence 全部存在且无冲突 | `sufficient=true`，进入 Diagnose |
| 缺口缩小、有新增证据、仍有候选专家 | `can_replan=true` |
| 无新增证据或缺口集合未缩小 | 提前停止，进入低置信度 Diagnose |
| 冲突仍存在 | `unresolved_conflict`，进入 Abstain |
| 轮次、Tool、Token 或 Deadline 耗尽 | `budget_exhausted`，进入 Partial Diagnosis |

不保存模型私有思维链，只持久化假设、专家/工具选择、Evidence ID、GapAnalysis
和 stop reason。

### 2. 只补查缺失证据

动态 LangGraph 使用 `SupervisorPlan.specialist_tools` 作为第一轮计划。Replan
会从 Manifest 允许的 Specialist 集合中筛选缺失证据对应的专家，并排除已经调用
的专家。每个调用使用：

```text
hash(run_id + specialist + tool_name + normalized incident + time window)
```

作为稳定 `dedupe_key`。补查结果追加到上一轮结果，不覆盖已有 Evidence；同一
专家和参数不会因为重启或重规划再次访问下游。

### 3. 预算与终态

- 动态图默认最多 3 轮；Skill Manifest 与请求共同限制 Tool Calls；
- `InvestigationGraph` 在跨轮次创建 InvocationContext 时扣除已消耗 Token，避免
  每轮重新获得完整预算；
- 冲突输出 `ABSTAIN`，并写入 `Diagnosis.abstain_reason`；
- 缺证据且无进展输出低置信度 `ABSTAIN`；
- 预算耗尽输出 `PARTIAL_DIAGNOSIS`，并保留 limitations；
- Prompt Injection 仍不能改变 Skill Allow-list、去重和终止条件。

## 验收结果

### 测试

- Agent 全量测试：`82 passed`；
- 新增 Gap Analyzer 的进度、冲突和预算测试；
- 动态图覆盖：充分证据、缺失证据补查、重复调用去重、无新增证据、冲突、审批
  中断、Checkpoint 恢复和多 Worker 恢复路径。

### 固定数据集 Replay

| Split | Root Cause Agreement | Citation Agreement | 平均轮次 | Official Calls | Candidate Calls |
| --- | ---: | ---: | ---: | ---: | ---: |
| Validation（24 cases） | 1.0 | 1.0 | 1.00 | 79 | 79 |
| Holdout（6 cases） | 1.0 | 1.0 | 1.00 | 21 | 21 |

报告：

- `services/agent/evals/reports/shadow-phase4-validation.json`
- `services/agent/evals/reports/shadow-phase4-holdout.json`

固定数据集没有触发需要补查的特殊缺口，因此平均轮次为 1；补查逻辑由动态
Fixture 测试覆盖。Tool Calls 没有增加，说明有界控制没有给正常 Case 引入额外
调用成本。

## 阶段边界

本阶段不实现 RAG、Critic 辩论、无限 ReAct 或 Executor 改造。高风险动作仍由
现有 Proposal、Core Approval 和 Executor 闭环负责。
