# Phase 4：安全修复闭环

## 本阶段交付

Phase 4 把 Phase 3 的“多 Agent 找原因”扩展为可演示的运维闭环：

`Diagnosis → Remediation Proposal → Human Approval → Deterministic Executor → Verification Agent`

- Remediation Agent 只生成结构化 `ToolCall`，没有生产系统凭证。
- Core 在 PostgreSQL 保存工具调用、审批、版本号、幂等键和执行结果。
- L3 回滚必须由已登录的 Incident 成员审批；`expected_version` 防止两个人同时决策。
- Executor 仅执行注册表中的 `rollback_demo_deployment`，拒绝任意 shell、未知工具和越权参数。
- Core、Executor、demo-order 三层共享幂等语义；相同 key 不会产生第二次回滚副作用。
- Verification Agent 只读查询回滚后的指标，要求 `v41 + 至少 100 请求 + 5xx ≤ 1%` 才宣布恢复。

## 为什么这样设计

LLM 擅长从非结构化证据中推理，但不适合成为权限边界。真正产生副作用的组件应当是确定性的：参数 schema 固定、工具白名单固定、凭证隔离、结果可审计。这样既保留 Agent 的推理能力，也把幻觉和 Prompt Injection 限制在“提案”层。

审批不是一个布尔字段，而是状态机：`PENDING → APPROVED/REJECTED/EXPIRED`。审批版本使用乐观锁，工具调用使用唯一幂等键。因为 HTTP 超时不等于执行失败，模型也预留了 `UNKNOWN_OUTCOME` 和可重试失败状态，这是面试时讨论分布式系统不确定性的入口。

## 本地验收（不要求 Docker）

```bash
cd services/core && GOCACHE=/tmp/relayops-go-core go test ./... && go vet ./...
cd services/executor && GOCACHE=/tmp/relayops-go-executor go test ./... && go vet ./...
cd services/demo-order && GOCACHE=/tmp/relayops-go-demo go test ./... && go vet ./...
cd services/agent && python -m pytest -q
cd apps/web && npm run lint && npm run build && npm test
```

完整演示时先向 `POST http://localhost:8090/api/demo/fault` 发送 `{"mode":"v42-regression"}`，然后在页面启动调查。诊断完成后应出现 L3 审批卡；点击批准后，时间线依次出现审批、工具完成、恢复验证事件。最后访问 `/api/demo/state`，应看到 `version=v41`、`rollback_count=1`、`failures=0`。

重复提交相同审批会因版本冲突返回 409；重复调用相同执行 key 时，Executor 返回 `replayed=true`，demo-order 的 `rollback_count` 仍为 1。

## 面试讲述重点

1. 为什么 Agent 没有执行权限：能力与权限分离，降低 Prompt Injection 的爆炸半径。
2. 为什么需要三层幂等：请求可能在 Core、Executor、目标服务任意一跳超时。
3. 为什么回滚后还要 Verification Agent：HTTP 200 只证明命令被接受，不证明业务 SLO 恢复。
4. 当前取舍：Executor 的结果缓存是单实例内存，最终副作用幂等由目标服务兜底；生产版应换为共享数据库/Redis，并增加 reconciliation worker 处理 `UNKNOWN_OUTCOME`。
