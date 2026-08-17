"""MCP Transport 抽象，以及 Allow-list 可观测性服务适配器。"""

from __future__ import annotations

import json
from typing import Any, Protocol

from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client

from .governance import GovernedTools
from .models import Evidence
from .tools import ToolRegistry, build_governed_tools


READ_ONLY_TOOLS = frozenset({"query_metrics", "query_logs", "query_deployments", "query_topology", "search_runbooks"})


class MCPProtocol(Protocol):
    async def list_tools(self) -> list[dict[str, Any]]:
        """发现远端 MCP 工具列表，供适配器过滤只读可观测性工具。"""
        ...

    async def call_tool(self, name: str, arguments: dict[str, Any]) -> Any:
        """调用远端 MCP 工具并返回结构化结果。"""
        ...


class StreamableHTTPMCPClient:
    def __init__(self, url: str, token: str, timeout: float = 5.0) -> None:
        """绑定 Streamable HTTP MCP 端点与内部 Token，只允许 HTTP(S)。"""
        if not url.startswith(("http://", "https://")):
            raise ValueError("MCP URL must use HTTP(S)")
        self.url = url
        self.token = token
        self.timeout = timeout

    async def list_tools(self) -> list[dict[str, Any]]:
        """向 MCP 服务发现工具名与输入 Schema。"""
        async with streamablehttp_client(self.url, headers=self._headers(), timeout=self.timeout) as streams:
            async with ClientSession(streams[0], streams[1]) as session:
                await session.initialize()
                result = await session.list_tools()
                return [{"name": tool.name, "inputSchema": tool.inputSchema} for tool in result.tools]

    async def call_tool(self, name: str, arguments: dict[str, Any]) -> Any:
        """调用 MCP 工具并解析 structuredContent 或 JSON 文本块。"""
        async with streamablehttp_client(self.url, headers=self._headers(), timeout=self.timeout) as streams:
            async with ClientSession(streams[0], streams[1]) as session:
                await session.initialize()
                result = await session.call_tool(name, arguments=arguments)
                if result.isError:
                    raise RuntimeError(f"MCP tool failed: {name}")
                if result.structuredContent is not None:
                    return result.structuredContent
                texts = [block.text for block in result.content if getattr(block, "type", None) == "text"]
                return json.loads("".join(texts))

    def _headers(self) -> dict[str, str]:
        """构造 MCP 内部认证头。"""
        return {"X-RelayOps-MCP-Token": self.token}


class MCPObservabilityAdapter:
    def __init__(self, client: MCPProtocol, *, server_name: str = "observability", allowed_servers: set[str] | None = None) -> None:
        """只允许名单内的可观测性 MCP 服务，拒绝未批准的远端工具源。"""
        self.client = client
        self.server_name = server_name
        self.allowed_servers = allowed_servers or {"observability"}
        if server_name not in self.allowed_servers:
            raise PermissionError(f"MCP server is not allowed: {server_name}")
        self._discovered: dict[str, dict[str, Any]] | None = None

    async def discover(self) -> dict[str, dict[str, Any]]:
        """发现并过滤只读工具，校验 Schema 为 object 后才能进入治理注册表。"""
        discovered = await self.client.list_tools()
        result: dict[str, dict[str, Any]] = {}
        for item in discovered:
            name = str(item.get("name", ""))
            if name in READ_ONLY_TOOLS:
                schema = item.get("inputSchema")
                if not isinstance(schema, dict) or schema.get("type") != "object":
                    raise ValueError(f"invalid MCP schema for {name}")
                result[name] = schema
        return result

    async def call(self, name: str, arguments: dict[str, Any]) -> list[Evidence]:
        """调用已发现的只读 MCP 工具，并把结果校验为 Evidence 数组。"""
        if name not in READ_ONLY_TOOLS:
            raise PermissionError(f"MCP tool is not allowed: {name}")
        if self._discovered is None:
            self._discovered = await self.discover()
        if name not in self._discovered:
            raise PermissionError(f"MCP server did not advertise allowed tool: {name}")
        payload = await self.client.call_tool(name, arguments)
        if isinstance(payload, dict) and "result" in payload:
            payload = payload["result"]
        if not isinstance(payload, list):
            raise ValueError("MCP tool result must be an Evidence array")
        return [Evidence.model_validate(item) for item in payload]


def build_mcp_tools(adapter: MCPObservabilityAdapter, schema_source: ToolRegistry) -> GovernedTools:
    """用内部工具 Schema 注册 MCP 处理器，保证 MCP 与内部路径遵守同一 Evidence 契约。"""
    template = build_governed_tools(schema_source)
    governed = GovernedTools()
    for spec in template.discover():
        async def handler(arguments: dict[str, Any], name: str = spec.name) -> list[Evidence]:
            """把治理层调用转发到对应的 MCP 只读工具。"""
            return await adapter.call(name, arguments)
        governed.register(spec, handler)
    return governed
