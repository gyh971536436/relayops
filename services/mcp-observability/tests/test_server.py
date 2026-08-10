import importlib.util
from pathlib import Path

import httpx


def load_server():
    path = Path(__file__).resolve().parents[1] / "server.py"
    spec = importlib.util.spec_from_file_location("relayops_mcp_server", path)
    module = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(module)
    return module


async def test_mcp_endpoint_fails_closed_without_token(monkeypatch) -> None:
    monkeypatch.delenv("MCP_INTERNAL_TOKEN", raising=False)
    server = load_server()
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=server.app), base_url="http://test") as client:
        response = await client.post("/mcp", json={})
    assert response.status_code == 401
