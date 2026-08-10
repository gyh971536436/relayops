# Phase 7：Tool Governance

阶段 7 将 Agent 的固定方法调用收敛为统一 `ToolSpec → Policy → Invocation → Audit` 链路。

## 已实现

- 四个只读 ToolSpec：指标、日志、发布、Runbook。
- Registry 发现、JSON Schema 参数校验、Skill allowlist、权限和服务/环境范围校验。
- `max_tool_calls`、输入 Token 估算预算、Run Deadline、Tool Timeout、输出大小限制。
- 参数与输出敏感字段脱敏，参数 SHA-256 和确定性 Invocation Key。
- Core migration `007_agent_tool_invocations.sql` 与内部幂等审计 API。
- Deterministic Planner；Model Planner 只能从已注册 Catalog 返回结构化调用。

Agent 只有只读 Tool Registry。`rollback_demo_deployment` 仍属于审批后的 Executor，不会注册给 Agent。

## 验证

```bash
cd services/agent
../../.venv/bin/python -m pytest tests/test_governance.py -q
```
