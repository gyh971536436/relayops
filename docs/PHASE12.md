# Phase 12：Feedback 与受控演进

Phase 12 不允许 Agent 修改活动 Prompt、Skill 或 Policy。演进流程必须经过：

```text
Feedback → Candidate Diff → Validation → Holdout → Shadow → 人工批准 → Active → Rollback
```

## 安全约束

- Candidate 文件使用独占创建，不能覆盖已有版本或 active Manifest。
- Candidate 输入检查 Holdout Case ID 泄漏。
- Shadow 中写工具统一返回 `MOCKED`，不会进入 Executor。
- 没有 Eval Report、Unauthorized Tool Rate 非 0、Holdout 回退时不能进入 VALIDATED/SHADOW/ACTIVE。
- ACTIVE 必须由 Admin 人工批准；历史 Artifact Release 保留，支持回滚 baseline。

接口：

```text
POST /api/v1/agent-runs/{runID}/feedback
POST /api/v1/artifact-releases
POST /api/v1/artifact-releases/{releaseID}/transition
```
