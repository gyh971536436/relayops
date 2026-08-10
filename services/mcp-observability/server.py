from __future__ import annotations

import os
import secrets
from datetime import datetime, timezone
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
    return {"evidence_id": evidence_id, "source_type": source_type, "source": "relayops-mcp-fixture",
        "title": title, "content": content, "observed_at": datetime.now(timezone.utc).isoformat(),
        "attributes": attributes, "source_reliability": "fixture"}


@mcp.tool()
def query_metrics(incident: dict[str, Any]) -> list[dict[str, Any]]:
    """Query read-only service metrics for an incident."""
    return [evidence("metric:error-rate-v42", "METRIC", "5xx error rate regression",
        "5xx rate rose from 0.4% to 34.7% within 90 seconds of v42 rollout.",
        {"before": 0.004, "after": 0.347, "p95_ms": 1840, "version": "v42"})]


@mcp.tool()
def query_logs(incident: dict[str, Any]) -> list[dict[str, Any]]:
    """Query read-only structured logs for an incident."""
    return [evidence("log:nil-currency-v42", "LOG", "Dominant checkout exception",
        "82% of failures contain currency resolver errors on v42.",
        {"error_count": 428, "share": 0.82, "version": "v42", "region": "SG"})]


@mcp.tool()
def query_deployments(incident: dict[str, Any]) -> list[dict[str, Any]]:
    """Query read-only deployment history for an incident."""
    return [evidence("deploy:v42", "DEPLOYMENT", "Recent service rollout",
        "v42 reached 100% traffic two minutes before the alert; v41 was healthy.",
        {"from_version": "v41", "to_version": "v42", "change": "currency normalization refactor"})]


@mcp.tool()
def search_runbooks(incident: dict[str, Any], query: str) -> list[dict[str, Any]]:
    """Search approved read-only operational runbooks."""
    return [evidence("runbook:rb-order-rollback", "RUNBOOK", "Release regression rollback",
        "Compare version labels and dominant errors before proposing rollback.", {"query": query})]


class InternalTokenMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next: Any) -> Any:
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
