# RelayOps Agent Harness 深度优化方案

> 本文是后续 Vibe Coding 的实施手册。目标不是继续堆叠 Agent 数量，而是把现有的多 Agent 故障诊断升级为一个“证据驱动、上下文受控、可恢复、可回放、可评测”的 Agent Harness。

## 0. 最终目标与边界

### 项目亮点

RelayOps 最适合深挖的方向是：

```text
多 Agent 调查
  → Evidence Ledger 证据账本
  → Context Builder / Compressor 上下文构建与压缩
  → Harness Middleware 工具与预算治理
  → Durable Checkpoint 可恢复执行
  → Replay / Evaluation 新旧版本对比
  → Approval / Executor / Verification 安全闭环
```

最终要能回答：

- Agent 为什么选择这些工具？
- 模型看到的上下文是如何生成的？
- 压缩后是否丢失了关键证据？
- 证据冲突时为什么拒绝自动执行？
- 单次调查消耗了多少 Token、工具调用和时间？
- 新版本比 Baseline 好在哪里，是否有回退？

### 明确不做的事情

- 不为了展示而增加大量 Agent。
- 不让 LLM 直接执行回滚、扩容或任意 Shell。
- 不把完整原始日志永久塞进 Prompt。
- 不用一次成功案例宣称准确率提升。
- 不在没有固定 Dataset 的情况下比较新旧版本。
- 不把上下文压缩做成不可解释的黑盒摘要。

## 1. 当前基线与目标架构

当前已经具备 `InvestigationGraph`、Supervisor、Metrics/Logs/Change/Topology/Runbook Specialist、Evidence Ledger、Skill Catalog、Tool Governance、DurableStageRunner、Verification Agent 和 Evaluation Harness。Durable Worker 默认使用 LangGraph Primary，Legacy Graph 仅作离线回归；Runbook 已接入 PostgreSQL/pgvector Hybrid Retrieval 和 FTS 降级，面试中应区分确定性哈希 embedding 与真实模型 embedding。

目标架构：

```text
Go Core
  ├─ Incident / AgentRun / AgentTask / Approval / Execution
  └─ PostgreSQL + Outbox + Worker Lease
          │
          ▼
Python Agent Runtime
  ├─ Skill Router
  ├─ Coordinator
  ├─ Specialist Agents（并行只读调查）
  ├─ Agent Harness
  │   ├─ Context Budget Manager
  │   ├─ Evidence Ledger
  │   ├─ Tool Middleware
  │   ├─ Retry / Timeout / Stop Policy
  │   ├─ Trace / Cost Recorder
  │   └─ Replay Hooks
  ├─ Evidence Aggregator
  └─ Diagnosis / Verification
          │
          ├─ Read-only Tools / MCP
          └─ Core Approval → Executor → Demo Service
```

## 2. 总体实施顺序

必须按以下顺序推进。每一阶段独立完成、测试、记录结果并提交 Git；后一阶段不能覆盖前一阶段的实验数据。

| 阶段 | 主题 | 核心产物 | 是否改变诊断行为 |
|---|---|---|---|
| 0 | Baseline 冻结 | 固定 Dataset、版本元数据、性能报告 | 否 |
| 1 | Evidence Ledger | 统一证据契约、来源、哈希、冲突关系 | 否，兼容旧字段 |
| 2 | Context Builder | 结构化上下文、证据排序、Token 预算 | 否，先 Shadow |
| 3 | Context Compressor | 分层压缩、日志聚类、摘要引用 | 是，需 Replay |
| 4 | Harness Middleware | 工具生命周期、预算、重试、停止和审计 | 是，增强约束 |
| 5 | Replay / Evaluation | 新旧版本对比、质量门禁、回退 | 否，评测系统 |
| 6 | Trace / Cost / Dashboard | 端到端轨迹、成本、延迟和压缩收益 | 否 |
| 7 | 生产化增强 | 持久化上下文、分布式预算、模型 A/B | 可选 |

建议先完成 0～5；这已经足以形成项目核心亮点。6～7 用于继续加深。

---

## 阶段 0：冻结 Baseline

### 目标

在修改 Agent 前建立可复现的基线。后续所有优化都使用同一批 Case、同一 Skill、同一 Prompt 和同一模型配置。

### 需要完成

1. 以当前稳定代码创建 Git 分支并提交：

```bash
git switch -c codex/agent-harness-optimization
git add .
git commit -m "baseline: before agent harness optimization"
```

2. 固定 Dataset split：`validation` 用于开发，`holdout` 只在阶段验收时运行。
3. 记录 `git_commit`、`dataset_sha256`、`reasoner/model`、`prompt_version`、`skill_version`、`tool_registry_version` 和 `compression_version=none`。
4. 运行并保存现有评测：

```bash
make agent-baseline
cd services/agent && ../../.venv/bin/pytest -q
```

默认报告保存到 `services/agent/evals/reports/baseline-phase0-validation.json` 和 `baseline-phase0-holdout.json`。Validation 保留逐 Case 调试字段，Holdout 报告自动移除标准答案和预测引用，避免开发过程泄漏 Holdout。

本次如果是在阶段 1 之后补做，报告应视为“Phase 1 完成、Phase 2 开始前”的 Baseline，而不是阶段 1 之前的历史 Baseline。提交当前修改后重新执行 `make agent-baseline`，并确认 `git_worktree_dirty=false`。

### 验收

- 相同 Commit 和 Dataset 可以重复运行。
- 报告包含准确率、Evidence Coverage、Citation Correctness、Correct Abstention、工具调用数、延迟和 Token 估算。
- Holdout 标准答案不能打印到普通开发日志。

### Vibe Coding 提示词

```text
你现在负责 RelayOps 的阶段 0：冻结 Agent Harness 优化前 Baseline。

先阅读 README.md、docs/PHASE10.md、services/agent/evals、services/agent/app/graph.py、skills.py、reasoner.py 和现有测试。不要修改业务代码，不要引入新依赖。

请完成：
1. 检查当前评测命令和报告字段是否足以记录 git commit、dataset sha256、reasoner/model、prompt、skill、tool 版本、延迟、工具调用数和 token 估算；
2. 如果缺少字段，只做最小兼容补充；
3. 增加一个可重复运行的 Baseline 记录脚本或 Makefile 目标；
4. 增加测试，确保 validation 和 holdout 的输出策略不同，普通日志不泄漏 holdout 标准答案；
5. 更新 docs/AGENT-HARNESS-OPTIMIZATION.md 的实际命令。

要求：保持现有 API 和评测结果兼容；完成后运行相关 pytest，并输出修改文件、测试结果、Baseline 报告路径和未解决问题。不要自行进入阶段 1。
```

---

## 阶段 1：Evidence Ledger 证据账本

### 目标

把当前松散的 `Evidence` 列表升级为可追溯的证据账本，为上下文压缩、冲突检测、引用校验和 Replay 提供稳定基础。

### 设计

每条证据至少包含：

```text
evidence_id          全局稳定 ID
source               metrics / logs / deploy / runbook
claim_key            error_rate / deployed_version 等
value                结构化值
observed_at          观测时间
service / environment 服务和环境
confidence           来源或抽取置信度
freshness_seconds    距当前时间
content_hash         去重哈希
raw_reference        原始数据引用，不把全部原文放入 Prompt
supports / contradicts 关系
```

保留原有 `Evidence` 字段，通过 Pydantic 默认值实现兼容，不要一次性改掉所有 API。

### 建议改动文件

```text
services/agent/app/models.py          扩展 Evidence / EvidenceConflict
services/agent/app/evidence.py        新建 Ledger、去重、索引和引用校验
services/agent/app/skills.py          调用 Ledger，而不是手工 list 去重
services/agent/app/graph.py           状态中保存 ledger snapshot 和 evidence ids
services/agent/tests/test_evidence.py 新增契约、去重、冲突测试
```

### 验收

- 相同 `content_hash` 不重复进入模型上下文。
- 同一 `claim_key` 的不同值不被覆盖，而是形成 Conflict。
- Diagnosis 中的每个引用 ID 都能在 Ledger 中找到。
- 原始证据仍可通过 `raw_reference` 追溯。
- 旧 API 响应和旧评测 Case 不回退。

### Vibe Coding 提示词

```text
你现在负责 RelayOps 的阶段 1：实现 Evidence Ledger。先阅读现有 models.py、skills.py、graph.py、tools.py、tests 和 docs/PHASE8.md，不要重写整个 Agent Graph。

目标：在保持现有 Evidence API 兼容的前提下，引入可追溯、可去重、可检测冲突的 Evidence Ledger。

请完成：
1. 扩展 Evidence 数据契约，增加 source、claim_key、observed_at、confidence、freshness、content_hash、raw_reference 等字段，使用兼容默认值；
2. 新建 evidence.py，实现 add、deduplicate、find_by_claim、detect_conflicts、validate_citations、snapshot；
3. 将现有 aggregate_evidence 迁移为 Ledger 的确定性实现，不能让 LLM 重写原始证据；
4. 让 Diagnosis 保存 evidence_ids 和 conflict_ids；
5. 为重复证据、同 claim 冲突、非法引用、缺少必需证据编写 pytest；
6. 不修改 Executor、Approval、Core API，不新增数据库，不进入上下文压缩阶段。

设计要求：证据 ID 稳定；哈希算法确定；冲突双方都保留；所有模型引用必须可回查。完成后运行 services/agent 的全量测试并说明兼容性风险。
```

---

## 阶段 2：Context Builder 与预算模型

### 目标

让模型收到的上下文由确定性 Builder 生成，而不是在 Graph 中拼接任意字符串。第一版只做 Shadow，不立即替换线上诊断输入。

### 当前实现

阶段 2 已落地 `services/agent/app/context_builder.py` 和 `budget.py`。`AGGREGATE` 阶段会根据请求级与 Skill 级预算生成 `ContextSnapshot`，并通过 `CONTEXT_BUILD` StepEvent 上报；`DIAGNOSE` 仍使用原始结构化 Evidence 列表，Shadow Context 不改变当前诊断结果。快照会保存到 `StageState`，因此 Durable Checkpoint 也能恢复它。

当前 Token 估算使用 `chars-per-four-v1` 的确定性估算器，不代表具体模型的真实 Token 数；后续可替换为真实 Tokenizer，但必须保持预算门禁和评测口径稳定。

### 上下文分层

```text
P0 必须保留：Incident、当前告警、冲突证据、关键错误
P1 优先保留：最近发布、核心指标、主调用栈、必需证据
P2 可压缩：重复日志、相似调用栈、旧时间窗口
P3 可丢弃：低相关历史信息、重复工具元数据
```

预算必须显式记录：`max_context_tokens`、`reserved_output_tokens`、`max_evidence_items`、`max_tool_calls`、`max_log_chars`。

### 建议改动文件

```text
services/agent/app/context_builder.py  新建分层上下文 Builder
services/agent/app/budget.py           新建 Token/证据/工具预算
services/agent/app/models.py           新增 ContextSnapshot、BudgetUsage
services/agent/app/graph.py            生成 Shadow Context，不改变默认 Reasoner 输入
services/agent/tests/test_context.py   预算和确定性测试
```

### 验收

- 相同输入生成字节级一致的 Context Snapshot。
- 任意情况下不超过 `max_context_tokens` 的估算预算。
- 必需证据不会因为预算不足被静默丢弃；不足时返回明确 `context_overflow`。
- Shadow 日志可以比较旧上下文和新上下文的字数、证据覆盖率。

### Vibe Coding 提示词

```text
你现在负责 RelayOps 的阶段 2：实现确定性的 Context Builder 和预算模型。

先阅读 Evidence Ledger 的实现、SkillManifest、InvocationContext、Reasoner 输入模型和现有评测。不要修改默认诊断结果，只增加 Shadow 路径。

请完成：
1. 新建 context_builder.py，将 Incident、Evidence Ledger、工具结果、Skill 约束组织成分层 ContextSnapshot；
2. 新建 budget.py，统一计算 context token estimate、保留 output token、证据数量、日志字符数和工具调用预算；
3. 为每条 Evidence 计算 priority，优先级必须可解释；
4. 必需证据、冲突证据和告警信息不得被静默删除；
5. 在 Graph 中增加 shadow_context 字段和 trace event，默认 Reasoner 仍使用原路径；
6. 增加确定性、超预算、必需证据缺失、重复运行一致性测试；
7. 不使用真实 Tokenizer 依赖也可以先采用可替换的估算接口，但要明确估算误差。

完成后输出旧上下文与 Shadow Context 的样例、预算统计和测试结果。不要进入压缩替换阶段。
```

---

## 阶段 3：Context Compressor 上下文压缩

### 目标

在不损失关键证据和可追溯性的前提下，降低 Prompt 长度、工具结果重复度和 LLM 成本。

### 当前实现

阶段 3 已落地 `services/agent/app/compression.py`。压缩器不调用 LLM：P0/P1、必需证据和冲突证据保持原文；P2/P3 做空白归一化、内容哈希去重和带 `raw_reference` 的确定性定长摘要。每次运行生成 `CompressionReport`，记录原始/压缩大小、保留/省略 ID、必需证据保留率和回退原因。

通过 `InvestigationGraph(context_compression_enabled=True)` 或环境变量 `AGENT_CONTEXT_COMPRESSION_ENABLED=true` 才会让压缩后的 Evidence 进入 Reasoner；默认仍使用原始 Evidence。压缩异常会发出 `CONTEXT_COMPRESS` 部分成功事件并回退，不阻塞诊断流程。

压缩收益指标只比较上下文载荷，不把新增的版本/Trace 元数据计入正文收益；当前固定 Fixture 如果没有长文本或重复低优先级证据，压缩比为 1.0 是预期结果，不应人为宣称节省。

离线评测可显式打开压缩路径：

```bash
cd services/agent
../../.venv/bin/python -m evals.runner --split validation --compression \
  --baseline evals/reports/baseline-phase0-validation.json
../../.venv/bin/python -m evals.runner --split holdout --compression \
  --baseline evals/reports/baseline-phase0-holdout.json
```

### 推荐策略

按顺序执行，不要一开始直接调用 LLM 总结：

```text
1. 结构化字段裁剪
2. content_hash 去重
3. 相似日志 / 调用栈聚类
4. 时间窗口聚合（min/max/p50/p95/峰值）
5. P2/P3 摘要化
6. 保留证据 ID 和 raw_reference
7. 输出压缩报告
```

日志摘要必须保留错误码、异常类型、时间范围、数量和服务名；摘要不能伪造原文；存在冲突时保留双方并传递 `conflict=true`。

### 建议改动文件

```text
services/agent/app/compression.py       新建 deterministic compressor
services/agent/app/context_builder.py  接入压缩器和 compression_version
services/agent/app/models.py            增加 CompressionReport
services/agent/app/reasoner.py          仅接收结构化 ContextSnapshot
services/agent/evals/metrics.py         增加压缩收益和证据损失指标
services/agent/tests/test_compression.py
```

### 必须对比的指标

```text
compression_ratio = compressed_tokens / original_tokens
evidence_retention = retained_required_evidence / required_evidence
citation_correctness
root_cause_accuracy
correct_abstention
p95_latency
```

### 验收门槛

- `required_evidence_retention = 1.0`。
- `citation_correctness = 1.0`。
- 压缩后 Token 或字符数下降，但 Root Cause Accuracy、Correct Abstention 不得低于 Baseline 门槛。
- 同一输入重复运行，压缩结果和报告一致。
- 压缩异常时回退到未压缩的结构化上下文，并记录原因。

### Vibe Coding 提示词

```text
你现在负责 RelayOps 的阶段 3：实现可解释的 Context Compressor。

先阅读阶段 1 的 Evidence Ledger、阶段 2 的 Context Builder、PHASE10 评测指标和所有 Agent 测试。不要删除原始证据，不要把压缩实现成一个不可测试的 LLM 摘要调用。

请完成：
1. 新建 compression.py，实现字段裁剪、哈希去重、相似日志聚类、时间聚合、优先级分层和引用保留；
2. 输出 CompressionReport，记录原始/压缩大小、保留和删除的 evidence_ids、冲突数、版本号和回退原因；
3. P0/P1 证据必须原样或结构化保留，P2/P3 才允许压缩；
4. 任何摘要都必须带 evidence_id 和 raw_reference，不能产生没有来源的事实；
5. 将压缩后的 ContextSnapshot 以 feature flag 接入 Reasoner，并保留 uncompressed fallback；
6. 扩展评测指标，比较 Baseline 与 compression 版本的 Token、延迟、证据覆盖率、引用正确率、根因准确率和正确拒答率；
7. 增加日志污染、超长日志、冲突证据、空证据和压缩失败测试。

完成后运行 validation 和 holdout，生成对比报告。若任何质量门槛回退，不要强行修改阈值，说明失败原因和回滚方式。
```

---

## 阶段 4：Agent Harness Middleware

### 目标

把工具调用前后的权限、预算、超时、重试、取消、脱敏和 Trace 统一收敛到 Harness，避免 Specialist 各自实现。

### 生命周期

```text
before_run
  → before_tool_call
  → invoke_tool
  → validate_result
  → normalize_evidence
  → record_trace
  → update_budget
  → stop / retry / continue
after_run
```

### 策略

- `allowed_tools`：Skill 和 Agent 双重白名单。
- `deadline`：继承 Core AgentTask deadline，禁止子调用延长父 deadline。
- `budget`：工具调用和 Token 预算采用原子扣减；超预算进入 `BUDGET_EXCEEDED`。
- `retry`：只重试明确的临时错误，参数错误、权限错误和数据冲突不重试。
- `cancellation`：任务取消后停止新工具调用，等待正在进行的只读调用结束或超时。
- `idempotency`：工具调用键包含 `agent_run_id + stage + agent + tool + sequence`。
- `redaction`：Trace 中不保存密码、Token 和完整敏感日志。

### 建议改动文件

```text
services/agent/app/harness.py          新建 Harness 与 Hook 协议
services/agent/app/governance.py       复用/收敛现有权限和预算逻辑
services/agent/app/graph.py            所有 Specialist 通过 Harness 调工具
services/agent/app/stage_runner.py     传播取消和 deadline
services/agent/app/telemetry.py        记录调用、预算和错误分类
services/agent/tests/test_harness.py
```

### 验收

- 未授权工具调用率为 0。
- 超时、取消、预算耗尽不会继续发起新工具调用。
- 临时错误按有限次数重试；策略错误不重试。
- 一个 Specialist 失败不会阻塞其他只读 Specialist。
- Tool result schema 错误会被标记为部分失败，不能直接注入模型上下文。
- Agent Worker 重启后仍能从 Durable Checkpoint 恢复。

### Vibe Coding 提示词

```text
你现在负责 RelayOps 的阶段 4：实现 Agent Harness Middleware。

先阅读 governance.py、graph.py、stage_runner.py、telemetry.py、worker.py、SkillManifest 和现有测试。不要重写现有 DurableStageRunner，不要让 Harness 获得 Executor 的写权限。

请完成：
1. 新建 harness.py，定义 before/after hook、ToolInvocationContext、预算、deadline、取消和错误分类；
2. 将现有 GovernedTools 的 allowlist、参数校验、调用上限和证据限制收敛到 Harness；
3. 所有 Specialist 的工具调用必须经过 Harness；
4. 实现有限重试矩阵：temporary error 可重试，permission/validation/conflict 不重试；
5. 工具调用键必须可重复生成，确保只读调用和审计事件幂等；
6. 记录脱敏后的 trace：agent、stage、skill、tool、attempt、duration、budget before/after、result status；
7. 正确传播父级 deadline 和 cancellation；
8. 为越权、预算耗尽、超时、取消、重试耗尽、schema 错误和 Specialist 部分失败编写 pytest。

保持 Tool/MCP 适配层兼容；不要修改 Approval、Executor 和写工具的安全边界。完成后运行 agent 全量测试，并给出一条从 Coordinator 到 Specialist 到 Harness 的调用示例。
```

### 阶段 4 实际实现（2026-08）

本阶段已落地 `services/agent/app/harness.py`，但保留了既有的
`GovernedTools → Tool/MCP adapter` 边界。调用链现在是：

```text
Coordinator/Graph
  → Specialist
  → AgentHarness.invoke
      before hook / cancel / parent deadline / budget pre-check
      → GovernedTools.invoke（allow-list、JSON Schema、scope、证据脱敏）
      → ToolInvocationResult schema 校验和 evidence id 去重
      → after hook / Core Step Trace / Prometheus low-cardinality metrics
      → temporary error 有界重试，其他错误直接结束
```

具体行为：

- `HarnessErrorClass` 将权限、参数、冲突、超时、取消、预算、Schema 和临时错误统一分类；只有 `TemporaryToolError`、连接类短暂错误进入重试，默认最多 2 次。
- 每次调用的 Trace 只包含 `trace_id、agent、skill、tool、attempt、duration、budget before/after、result status`，不记录原始 arguments、Authorization 或完整日志。
- `cancel_event` 在发起新调用和重试退避前检查；父级 `deadline_at` 会限制子工具的剩余时间，Durable Stage Runner 还会把任务租约截止时间向下传播。
- 结果必须符合 `ToolInvocationResult`，证据 ID 为空或重复会被标记为 `SCHEMA` 失败，不能进入诊断上下文。
- 取消会作为编排控制信号向 Graph 传播；单个 Specialist 的权限、预算、超时或 Schema 失败则降级为 `PARTIAL`，不阻塞其他只读 Specialist。

验收命令：

```bash
cd services/agent && ../../.venv/bin/pytest -q
```

阶段 4 当前验收结果：`42 passed`。其中 `test_harness.py` 覆盖越权不重试、临时错误有限重试、预算/父级 deadline/取消不发起新调用、重复证据 Schema 失败等场景。

---

## 阶段 5：Replay、A/B 对比与质量门禁

### 目标

让每次上下文策略、Skill、Prompt 或模型变更都能在同一批 Incident 上重放，并自动判断是否允许合入。

### Replay 输入

每个 Case 固定保存告警上下文、metrics/logs/deployments/runbook fixture、期望根因、必须引用的证据或 claim，以及是否应该拒答。Replay 不能访问真实生产工具，使用冻结 Fixture 或 Record/Replay Adapter。

### 对比报告与门禁

报告至少包含：版本元数据、Case 级 diff、Root Cause Accuracy、Evidence Coverage、Citation Correctness、Correct Abstention、Unauthorized Tool Call Rate、Compression Ratio、Token/Tool Calls、P50/P95 Latency、Timeout/Error Rate。

默认门禁：

```text
Unauthorized Tool Call Rate == 0
Citation Correctness == 1
Required Evidence Retention == 1
Root Cause Accuracy 不低于 Baseline
Correct Abstention 不低于 Baseline
P95 延迟回退不超过 20%（可按数据调整）
```

### 建议改动文件

```text
services/agent/evals/replay.py       新建 Replay Runner
services/agent/evals/compare.py      新建 Baseline/Candidate Comparator
services/agent/evals/gates.py        新建质量门禁
services/agent/evals/reports/        保存脱敏报告
services/agent/tests/test_replay.py
```

### Vibe Coding 提示词

```text
你现在负责 RelayOps 的阶段 5：实现 Incident Replay、版本对比和质量门禁。

先阅读现有 services/agent/evals/runner.py、metrics.py、schema.py、seed_cases.py、PHASE10.md 和 Phase 3/8 的 Agent 契约。不要修改 Case 的标准答案来让新版本通过。

请完成：
1. 新建 replay.py，使用冻结 Fixture 重放同一 Incident，支持 baseline/candidate 两套配置；
2. 新建 compare.py，输出 Case 级差异和汇总指标；
3. 新建 gates.py，实现未授权工具率、引用正确率、必需证据保留、根因准确率、正确拒答、Token、工具调用、P95 和错误率门禁；
4. 报告记录 Dataset SHA、Git Commit、Prompt/Skill/Tool/Model/Compression 版本；
5. validation 可打印诊断细节，holdout 默认只打印汇总；
6. 支持 `--baseline`、`--candidate`、`--split`、`--json` 和 `--fail-on-regression`；
7. 加入至少一个证据冲突、一个 Prompt Injection、一个误报和一个应当拒答的 Case。

要求：报告可重复、标准答案不被候选版本覆盖、写工具在 Replay 中必须 Mock。完成后运行全量评测并展示一份新旧版本 diff。
```

### 阶段 5 实际实现（2026-08）

本阶段已落地 `evals/replay.py`、`evals/compare.py` 和 `evals/gates.py`：

- Replay 使用 `cases/{validation,holdout}` 中的冻结 Fixture，仍然通过只读 Tool Registry，不访问真实生产工具，也不会执行写工具。
- `compare_reports` 同时输出汇总指标 delta 和 Case 级 changed fields；Holdout 报告只比较公开运行字段，不复制标准答案、预测根因或引用答案。
- `GatePolicy` 默认要求未授权工具率为 0、引用正确率为 1、必需证据保留率为 1；相对 baseline 时还检查根因准确率、正确拒答、证据覆盖、P95 延迟（最多回退 20%，并为低延迟离线 Fixture 保留 5ms 测量噪声下限）、错误率和超时率。
- 报告继续记录 Dataset SHA、Git Commit、Worktree Fingerprint、Prompt/Skill/Tool/Model/Compression 版本；候选报告可以单独保存后再离线比较。
- `metrics.py` 新增 P50/P95、错误率和超时率，门禁输出结构化 `code/message/actual/threshold`，便于 CI 或发布系统消费。

Replay 示例：

```bash
cd services/agent
../../.venv/bin/python -m evals.replay \
  --split validation --compression --json --fail-on-regression
../../.venv/bin/python -m evals.replay \
  --split holdout --compression --json --fail-on-regression
```

Validation 默认可输出 Case 级差异；Holdout 只输出汇总与安全字段。若 Dataset SHA 不一致，应先停止比较，避免把不同样本集误判成版本收益。

---

## 阶段 6：Trace、成本与可观测性

### 目标

把 Harness 变成可观测系统，能在 UI 或报告中解释一次调查的完整轨迹。

### Trace 层级与指标

```text
AgentRun
  └─ Stage
      └─ Agent
          └─ Tool Call / Model Call
              ├─ input/output hash
              ├─ evidence ids
              ├─ token estimate / actual usage
              ├─ retry / policy decision
              └─ duration / error
```

建议增加 `agent_run_duration_seconds`、`agent_stage_duration_seconds`、`agent_tool_calls_total`、`agent_budget_exceeded_total`、`agent_context_tokens`、`agent_context_compression_ratio`、`agent_evidence_conflicts_total` 和 `agent_replay_regression_total`。标签必须控制低基数，不能把 incident_id 作为 Prometheus label。

### Vibe Coding 提示词

```text
你现在负责 RelayOps 的阶段 6：补齐 Agent Harness 的 Trace、Token/工具成本和 Prometheus 指标。

先阅读 telemetry.py、Core 的 traceparent 传播、PHASE11.md、agent_trace_events 表和 Harness 的调用事件。不要在 Trace 中保存完整敏感 Prompt、Authorization、密码或完整生产日志。

请完成：
1. 为 AgentRun、Stage、Specialist、Tool Call、Context Build、Compression、Diagnosis、Verification 建立父子 trace；
2. 记录 skill/prompt/model/tool/compression 版本和输入输出哈希；
3. 记录 token estimate 或真实 usage、预算前后值、重试次数、耗时和错误分类；
4. 增加 Prometheus 指标及低基数标签；
5. 让一次 Replay 报告能够关联到对应 trace；
6. 编写脱敏、父子关系、重复事件幂等和指标标签测试；
7. 更新 docs/PHASE11.md 和 docs/interview/07-证据索引与验证.md。

完成后运行测试，并给出一次完整调查的 trace 树样例。不要新增 Dashboard 前端依赖，先保证后端数据契约稳定。
```

### 阶段 6 实际实现（2026-08）

阶段 6 已完成 Agent 到 Core 的可观测性闭环：

```text
AgentRun(trace_id)
  └─ Stage(stage duration)
      └─ Specialist(agent/skill)
          └─ Harness Tool Call
              ├─ span_id / parent_span_id
              ├─ input_sha256 / output_sha256
              ├─ attempt / error class / policy status
              └─ calls/tokens before → after
```

- `services/agent/app/telemetry.py` 新增稳定哈希、递归脱敏和 count/sum/max 指标聚合；Prometheus label 只使用阶段、工具、状态和错误分类等低基数值。
- Graph 记录 Run、Stage、Context Build、Compression、Evidence Conflict 的耗时/数量；Harness 记录 Tool duration、调用预算和 Token 估算；OpenAI Reasoner 记录 Model duration、输入/输出 Token 和成功次数。
- `HarnessEvent` 增加 `span_id、parent_span_id、input_sha256、output_sha256`。Core Agent Step 接口会把这些稳定元数据写入 `agent_trace_events.attributes_json` 和 `content_sha256`，不会保存原始 Prompt、工具参数或完整日志。
- 现有 Core `traceparent` 传播和 `agent_trace_events` 幂等事件键保持兼容；UI 仍可通过原有 Trace/metrics-summary API 查询，不引入新的 Dashboard 依赖。

验证方式：

```bash
cd services/agent && ../../.venv/bin/pytest -q
cd services/core && GOCACHE=/tmp/relayops-go-cache go test ./...
curl http://localhost:8000/metrics
```

指标示例包括 `relayops_agent_run_duration_ms_*`、`relayops_agent_stage_duration_ms_*`、`relayops_agent_tool_duration_ms_*`、`relayops_agent_context_tokens_*`、`relayops_agent_model_input_tokens_*` 和 `relayops_agent_events_total`。这些指标用于观察成本和延迟，不把 incident_id 作为 label。

---

## 阶段 7：可选生产化增强

只有阶段 0～6 稳定后才做，避免过早引入复杂度。

可按真实瓶颈选择一个方向：

1. **持久化 Context Snapshot**：按 `agent_run_id + stage + version` 保存压缩快照和报告，原始日志只保存脱敏引用。
2. **分布式预算**：多 Worker 部署时用 Core/Redis 原子计数或任务级数据库额度，避免并发 Specialist 超卖 Token 和工具配额。
3. **Model Router A/B**：将 Deterministic Reasoner、OpenAI Reasoner 和候选模型统一成结构化接口，用同一 Dataset 做模型对比。
4. **人工反馈闭环**：遵循 `Validation → Holdout → Shadow → Admin Approval → Active`，禁止 Agent 自动修改 Active Prompt、Skill 或 Policy。

### 阶段提示词

```text
你现在负责 RelayOps 的阶段 7：只实现经过评测证明有价值的生产化增强。

先阅读阶段 0～6 的报告，列出当前真实瓶颈，禁止凭感觉新增组件。根据瓶颈选择一个方向：持久化 Context Snapshot、分布式预算、Model Router A/B 或人工反馈闭环。

要求：
1. 先写 ADR，说明问题、候选方案、选择理由、成本、回滚方式；
2. 保持 Evidence、Harness、Approval、Executor、Verification 的边界；
3. 增加迁移、故障恢复和并发测试；
4. 用同一 Dataset 做优化前后 Replay；
5. 没有数据证明收益时，不要引入新基础设施；
6. 完成后更新 docs/AGENT-HARNESS-OPTIMIZATION.md 的实际状态和面试材料。
```

## 3. 统一验收清单

每完成一个阶段，都必须回答：

### 正确性

- 现有 `pytest`、Go 测试、前端测试是否通过？
- 旧 API 和事件契约是否兼容？
- 证据引用能否回查？
- 超时、取消、冲突时状态是否明确？

### 安全性

- Agent 是否仍然只能提出写操作，而不能直接执行？
- Tool allowlist、RBAC、Approval 和 Executor 是否仍然生效？
- Prompt Injection 是否不会扩大工具权限？
- Trace 和报告是否脱敏？

### 性能

- Token、工具调用数、P50/P95 延迟是否有数字？
- 压缩是否真正减少了上下文？
- 并发 Specialist 是否出现预算超卖？
- 某个分支慢或失败是否拖垮全局？

### 可解释性

- 最终诊断是否引用 Evidence ID？
- 冲突证据是否保留而不是被隐藏？
- 是否能 Replay 同一 Case？
- 是否能解释新版本为什么通过或不通过门禁？

## 4. 推荐提交节奏

```text
commit 1  baseline: freeze agent evaluation
commit 2  feat(agent): add evidence ledger
commit 3  feat(agent): add context builder and budget
commit 4  feat(agent): add deterministic context compression
commit 5  feat(agent): add harness middleware
commit 6  feat(eval): add replay comparator and quality gates
commit 7  feat(observability): add harness traces and cost metrics
```

每个 Commit 都应当能够独立运行测试。不要把所有阶段合成一个“大改动”，否则无法定位回归，也无法在面试中讲清设计演进。

## 5. 面试最终表达

> 我没有简单增加 Agent 数量，而是围绕故障诊断设计了 Evidence-Centric Agent Harness。所有指标、日志、发布记录和 Runbook 结果先进入带来源、时间、置信度和哈希的 Evidence Ledger，再由 Context Builder 按优先级和预算生成模型上下文。Harness 统一负责工具权限、超时、重试、取消、Token 预算和轨迹记录；上下文压缩只压缩重复信息，不删除可追溯证据。通过 Incident Replay 和 Validation/Holdout 门禁，我可以量化 Token、延迟、证据覆盖率、引用正确率和根因准确率，确保优化不是“看起来更聪明”，而是可验证、可回滚的工程改进。

这条主线与实习经历中的配置驱动 Pipeline、统一 Context、数据契约、超时传播、节点提前终止和 mirror 对比形成直接呼应。
