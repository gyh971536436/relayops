# Phase 10：Incident Evaluation Harness

阶段 10 提供 30 个版本化 Case：24 个 Validation、6 个 Holdout，覆盖发布回归、数据库池耗尽、依赖故障、正常/误报、证据冲突和 Prompt Injection。

## 执行

```bash
cd services/agent
../../.venv/bin/python -m evals.runner --split validation
../../.venv/bin/python -m evals.runner --split holdout
```

## 阶段 0 Baseline

在开始 Agent Harness 优化前，使用仓库根目录的 Makefile 生成两个固定报告：

```bash
make agent-baseline
```

默认输出：

```text
services/agent/evals/reports/baseline-phase0-validation.json
services/agent/evals/reports/baseline-phase0-holdout.json
```

报告会记录 Dataset SHA-256、Git Commit、工作区是否有未提交修改、工作区指纹、Reasoner/Prompt/Skill/Tool 版本和评测指标。`git_worktree_dirty=true` 时，报告仍然可用于本地比较，但提交代码后应重新运行 Baseline，得到干净且可复现的版本。

Validation 报告保留逐 Case 详情用于调试；Holdout 报告只保留 Case 的公开运行信息和汇总指标，不保存 `expected_root_causes`、`required_evidence`、`predicted_root_cause`、引用 ID 等标准答案或预测细节。

报告包含 Dataset SHA-256、Git Commit、工作区指纹、模型/Prompt/Skill/Tool 版本、分类指标、延迟、工具数和 Token 估算。普通 Holdout 命令只在终端打印汇总，不打印逐 Case 标准答案；落盘报告同样会脱敏。

门禁至少保证：Unauthorized Tool Call Rate 为 0、Citation Correctness 为 1；传入相同 split 的 Baseline 后，还会阻止 Evidence Coverage、Root Cause Accuracy 和 Correct Abstention 回退。

当前结果是确定性 Fixture Baseline，不代表真实 LLM 的线上性能，也不能写成生产准确率。
