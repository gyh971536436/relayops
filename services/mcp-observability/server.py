from __future__ import annotations

import os
import secrets
import hashlib
from datetime import datetime, timezone
"""本地 MCP 可观测性服务，暴露经过认证的只读证据工具。"""

from typing import Any

from mcp.server.fastmcp import FastMCP
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse
import uvicorn


mcp = FastMCP(
    "RelayOps Observability",
    instructions="Read-only incident evidence. No remediation or executor credentials.",
    host="0.0.0.0", port=8100, stateless_http=True, json_response=True,
)


def evidence(evidence_id: str, source_type: str, title: str, content: str, attributes: dict[str, Any]) -> dict[str, Any]:
    """组装只读证据对象，供调查 Agent 引用而不接触执行面。"""
    return {"evidence_id": evidence_id, "source_type": source_type, "source": "relayops-mcp-fixture",
        "title": title, "content": content, "observed_at": datetime.now(timezone.utc).isoformat(),
        "attributes": attributes, "source_reliability": "fixture"}


@mcp.tool()
def query_metrics(incident: dict[str, Any]) -> list[dict[str, Any]]:
    """返回演示 Incident 的只读指标证据，供 Metrics Agent 引用回归幅度。"""
    return [evidence("metric:error-rate-v42", "METRIC", "5xx error rate regression",
        "5xx rate rose from 0.4% to 34.7% within 90 seconds of v42 rollout.",
        {"before": 0.004, "after": 0.347, "p95_ms": 1840, "version": "v42"})]


@mcp.tool()
def query_logs(incident: dict[str, Any]) -> list[dict[str, Any]]:
    """返回演示 Incident 的只读日志证据，供 Logs Agent 定位主导异常。"""
    return [evidence("log:nil-currency-v42", "LOG", "Dominant checkout exception",
        "82% of failures contain currency resolver errors on v42.",
        {"error_count": 428, "share": 0.82, "version": "v42", "region": "SG"})]


@mcp.tool()
def query_deployments(incident: dict[str, Any]) -> list[dict[str, Any]]:
    """返回演示 Incident 的只读发布证据，供 Deploy Agent 对齐版本切换窗口。"""
    return [evidence("deploy:v42", "DEPLOYMENT", "Recent service rollout",
        "v42 reached 100% traffic two minutes before the alert; v41 was healthy.",
        {"from_version": "v41", "to_version": "v42", "change": "currency normalization refactor"})]


@mcp.tool()
def query_topology(incident: dict[str, Any]) -> list[dict[str, Any]]:
    """返回演示服务依赖和 Trace 调用边，供 Topology Agent 判断传播方向。"""
    service = str(incident.get("service_name", "order-service"))
    return [evidence(
        f"topology:{service}->inventory-service", "TOPOLOGY", f"{service} calls inventory-service",
        f"{service} -> inventory-service: downstream timeout",
        {"source_service": service, "target_service": "inventory-service", "relation": "calls",
         "latency_ms": 2200, "error_rate": 0.71, "claim_key": "dependency:inventory-service",
         "claim_value": "downstream timeout"})]


@mcp.tool()
def search_runbooks(incident: dict[str, Any], query: str) -> list[dict[str, Any]]:
    """搜索已审核的只读 Runbook，供调查图提出回滚建议前核对操作约束。"""
    content = "Compare version labels and dominant errors before proposing rollback."
    return [evidence("runbook:rb-order-rollback:v1:0", "RUNBOOK", "Release regression rollback",
        content, {"query": query, "document_id": "rb-order-rollback", "chunk_id": "rb-order-rollback:v1:0",
                  "version": "v1", "content_hash": hashlib.sha256(content.encode()).hexdigest(),
                  "score_breakdown": {"lexical": 1.0, "vector": 0.0, "metadata": 1.0, "verified": 1.0, "recency": 1.0, "total": 1.0},
                  "citation_text": content, "verified": True})]


class InternalTokenMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next: Any) -> Any:
        """校验 MCP 内部 Token，拒绝未授权的只读证据查询。"""
        expected = os.getenv("MCP_INTERNAL_TOKEN", "")
        provided = request.headers.get("X-RelayOps-MCP-Token", "")
        if not expected or not provided or not secrets.compare_digest(provided, expected):
            return JSONResponse({"error": "unauthorized"}, status_code=401)
        return await call_next(request)


app = mcp.streamable_http_app()
app.add_middleware(InternalTokenMiddleware)


if __name__ == "__main__":
    if not os.getenv("MCP_INTERNAL_TOKEN", ""):
        raise RuntimeError("MCP_INTERNAL_TOKEN must not be empty")
    uvicorn.run(app, host="0.0.0.0", port=8100)
