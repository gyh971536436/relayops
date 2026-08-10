# Phase 10：Incident Evaluation Harness

阶段 10 提供 30 个版本化 Case：24 个 Validation、6 个 Holdout，覆盖发布回归、数据库池耗尽、依赖故障、正常/误报、证据冲突和 Prompt Injection。

## 执行

```bash
cd services/agent
../../.venv/bin/python -m evals.runner --split validation
../../.venv/bin/python -m evals.runner --split holdout
```

报告包含 Dataset SHA-256、Git Commit、模型/Prompt/Skill/Tool 版本、分类指标、延迟、工具数和 Token 估算。普通 Holdout 命令只在终端打印汇总，不打印逐 Case 标准答案。

门禁至少保证：Unauthorized Tool Call Rate 为 0、Citation Correctness 为 1；传入相同 split 的 Baseline 后，还会阻止 Evidence Coverage、Root Cause Accuracy 和 Correct Abstention 回退。

当前结果是确定性 Fixture Baseline，不代表真实 LLM 的线上性能，也不能写成生产准确率。
