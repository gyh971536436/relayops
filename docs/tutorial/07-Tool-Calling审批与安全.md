# 07 Tool Calling、审批与安全

## 1. Tool 契约

每个工具声明：

```text
name, description, input_schema, output_schema
timeout, risk_level, required_permission
idempotency_strategy, retry_policy, output_limit
```

第一批工具：

- `query_metrics`：读。
- `query_logs`：读。
- `get_recent_deployments`：读。
- `search_runbooks`：读。
- `restart_demo_instance`：写，需审批。
- `rollback_demo_deployment`：高风险写，需审批。

## 2. 风险分级

- L0：纯读取，如查指标。
- L1：低风险写，如创建跟进任务。
- L2：会改变服务状态，如重启演示实例。
- L3：高影响操作，如回滚或删除；MVP 只在演示沙箱中开放。

L2/L3 一律审批，而且服务端重新计算风险，不信任模型自报的 risk level。

## 3. 安全执行流程

```text
LLM 提出 ToolCall
-> JSON Schema/Pydantic 校验
-> 重新鉴权与 RBAC
-> 目标资源范围校验
-> 风险分级
-> 幂等键检查
-> 自动执行或创建 Approval
-> 限时执行
-> 保存结果与审计
-> 验证业务效果
```

## 4. 幂等的核心场景

回滚 API 已执行成功，但网络中断导致 Agent 超时。不能直接重试。

幂等键示例：

```text
incident-102:rollback:order-service:staging:v41
```

Tool Executor 保存状态：`RUNNING/SUCCEEDED/FAILED_RETRYABLE/FAILED_FINAL`。相同 Key 重试时返回已有结果，不重复制造副作用。

## 5. 审批恢复

审批界面展示工具、参数、理由、证据、预期影响、回退计划和过期时间。批准时再次检查：

- Approval 是否 Pending 且未过期。
- Incident/AgentRun 是否仍允许执行。
- 目标当前版本是否仍等于建议时版本。
- 审批人当前是否有权限。
- 幂等键是否已执行。

## 6. Prompt Injection 防御

- 日志、文档、聊天和 Tool Output 都标记为不可信数据。
- 外部内容不能更改 System Policy 或权限。
- 禁止将自由 Shell 暴露给模型，写工具使用固定操作模板。
- 工具的真实凭证不进入模型 Context。
- 所有输出限长、脱敏并带来源。

## 7. MCP 的位置

第一版先完成内部 Tool Registry，第二阶段再将可观测、知识库等工具暴露成 MCP Server。MCP 只标准化发现与调用，不替代鉴权、审批、幂等和审计。

