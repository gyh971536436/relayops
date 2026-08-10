# Phase 9：Read-only MCP

阶段 9 新增独立 `mcp-observability` 服务，通过官方 Python SDK `mcp==1.27.2` 和 Streamable HTTP 暴露四个只读工具。

## 安全边界

- MCP 服务不包含 Executor 凭证或写工具。
- `X-RelayOps-MCP-Token` 缺失、空配置或不匹配时关闭访问。
- Agent 只允许配置中的 `observability` Server 和四个工具。
- Discovery 不授予权限；调用仍经过 Phase 7 allowlist、预算、超时、Schema、脱敏和 Core 审计。
- `AGENT_TOOL_TRANSPORT=internal|mcp` 显式切换，不接受任意 transport。

本地切换：

```bash
AGENT_TOOL_TRANSPORT=mcp docker compose up --build
```

采用 Streamable HTTP 是因为它是官方推荐的生产传输；SDK 固定版本以避免依赖升级改变协议行为。
