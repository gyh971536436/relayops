# Agent 架构升级阶段 0：基线与契约报告

## 1. 状态

阶段 0 已完成，未切换正式 Agent 编排路径，未新增 Topology Agent、RAG、Executor 行为或外部依赖。

## 2. 本阶段产物

- `services/agent/app/models.py`
  - 新增 `SupervisorPlan`；
  - 新增 `SpecialistRequest`；
  - 新增 `SpecialistResult`；
  - 新增 `InvestigationControlState`；
  - 新增 `ActionProposal`。
- `services/agent/tests/test_phase0_contracts.py`
  - 覆盖契约往返序列化；
  - 覆盖旧 `StartRunRequest` 默认值兼容；
  - 覆盖控制面模式和轮次边界；
  - 覆盖动作风险等级和 Proposal Hash 格式。
- `docs/adr/007-agent-upgrade-baseline.md`
  - 冻结 Core、LangGraph Checkpointer 和 Evidence 的职责边界。
- `docs/项目选型.md`
  - 工作区中已增加实施路线入口；该阶段开始前已经是未提交文档，因此未纳入本阶段 Commit。
- `docs/interview/`
  - 修正 LangGraph 当前使用状态：稳定主路径为自研 asyncio，动态 `StateGraph` 为 Shadow 候选路径。
- `services/agent/evals/reports/baseline-phase0-validation.json`
- `services/agent/evals/reports/baseline-phase0-holdout.json`

## 3. 当前代码事实

| 能力 | 当前事实 |
|---|---|
| 稳定调查路径 | `InvestigationGraph`，自研 `GraphState + asyncio` 四阶段 |
| 动态候选路径 | `DynamicInvestigationGraph`，使用 LangGraph StateGraph、SQLite Checkpointer 和 Interrupt |
| 默认 Worker 模式 | `off`；显式 `shadow` 才运行动态候选图 |
| 业务事实来源 | Core/PostgreSQL |
| Agent 图状态 | LangGraph Checkpointer 或当前 SQLite Saver |
| 评测 Reasoner | Deterministic Reasoner |
| 评测数据 | 24 Validation + 6 Holdout |
| Runbook | 轻量离线检索，不是完整生产 RAG |

## 4. 测试结果

执行命令：

```bash
cd services/agent
../../.venv/bin/python -m pytest -q
```

结果：

```text
66 passed in 2.54s
```

## 5. 基线结果

执行命令：

```bash
cd services/agent
../../.venv/bin/python -m evals.baseline
```

### Validation

- Case 数量：24
- Dataset SHA-256：`a343f1b2cd465322a7917897503b89b2333ece868b7c6080662737dd62156e64`
- Skill Selection Accuracy：1.0
- Root Cause Top-1 Accuracy：1.0
- Correct Abstention Rate：1.0
- Terminal State Accuracy：1.0
- Required Evidence Coverage：0.7916666667
- Citation Correctness：1.0
- Unauthorized Tool Call Rate：0.0
- Average Latency：12.2083 ms
- P50 Latency：12 ms
- P95 Latency：14 ms
- Average Tool Calls：3.8333
- Error Rate：0.0
- Timeout Rate：0.0

报告：[baseline-phase0-validation.json](../../services/agent/evals/reports/baseline-phase0-validation.json)

### Holdout

- Case 数量：6
- Dataset SHA-256：`988ffdabeda676d1725e759423e457972a264de5bf0768d82676d5e4cf291b8d`
- Skill Selection Accuracy：1.0
- Root Cause Top-1 Accuracy：1.0
- Correct Abstention Rate：1.0
- Terminal State Accuracy：1.0
- Required Evidence Coverage：0.6666666667
- Citation Correctness：1.0
- Unauthorized Tool Call Rate：0.0
- Average Latency：12.5 ms
- P50 Latency：13 ms
- P95 Latency：14 ms
- Average Tool Calls：3.8333
- Error Rate：0.0
- Timeout Rate：0.0

报告：[baseline-phase0-holdout.json](../../services/agent/evals/reports/baseline-phase0-holdout.json)

## 6. 可复现性说明

基线报告记录了：

- Git Commit：`87bd665f1dd732d629bfe79cc7880f40fa2b39fe`；
- `git_worktree_dirty=true`；
- 工作区指纹；
- Dataset SHA-256；
- Deterministic Reasoner、Prompt、Skill 和 Tool 版本。

`git_worktree_dirty=true` 是因为阶段 0 开始前工作区已经存在用户未提交改动，同时阶段文档和契约也在本次运行前处于未提交状态。该状态已如实写入报告，不能把本次结果描述为干净工作区的生产基线。

## 7. 解释边界

- 以上准确率来自确定性 Fixture，不代表真实 LLM 的线上效果；
- P50/P95 是本地离线运行耗时，不是生产容量结论；
- Required Evidence Coverage 暴露了当前 Fixture 中部分 Case 的证据要求与实现覆盖之间仍有差距；
- 阶段 1 需要在保持质量门禁的前提下验证 LangGraph Primary；
- 阶段 3 需要补齐统一 Specialist 契约和 Topology Agent；
- 阶段 5 需要补齐可降级的 Hybrid RAG。

## 8. 阶段 0 验收结论

阶段 0 验收通过：

- 现有 Agent 测试通过；
- 新增契约有独立测试；
- Validation/Holdout 基线已生成；
- Holdout 报告脱敏规则保持有效；
- Core 与 LangGraph 的职责边界已记录；
- 旧面试文档已修正为“稳定 asyncio 主路径 + LangGraph Shadow 候选路径”；
- 未进入阶段 1 实现。
