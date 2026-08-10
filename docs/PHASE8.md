# Phase 8：Skill Runtime

阶段 8 使用版本化 JSON Manifest 决定不同事故的调查方式，不再固定运行相同四分支。

## Skill Catalog

- `release_regression`
- `database_pool_saturation`
- `dependency_failure`
- `generic_investigation`

每个 Manifest 声明匹配条件、指令、允许工具、必需证据、步骤/调用/Token/时间预算、停止条件和输出 Schema，并计算 SHA-256。

确定性 Router 优先使用 `fault_type`、Alert labels 和标题词组。Model Router 的选择如果不在 Catalog 或置信度不足，会退回 generic。Checkpoint 记录 Skill ID、版本和 Manifest SHA。

Core migration `008_skill_runtime.sql` 为 Checkpoint 增加独立的 `manifest_sha256` 列；后续 Trace/Feedback/Execution migration 编号依次顺延。

Evidence 按内容哈希去重；同一 claim 的不同值会作为 Conflict 同时保留。缺少必需证据或存在冲突时，诊断置信度最多为 0.49，并改为请求人工输入，不能生成写操作提案。
