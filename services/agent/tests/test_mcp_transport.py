from uuid import uuid4

import pytest

from app.mcp_transport import MCPObservabilityAdapter
from app.models import IncidentContext
from app.tools import FixtureObservabilitySource


class FakeMCP:
    async def list_tools(self):
        return [{"name": "query_metrics", "inputSchema": {"type": "object"}},
                {"name": "rollback_demo_deployment", "inputSchema": {"type": "object"}}]

    async def call_tool(self, name, arguments):
        return [{"evidence_id": "metric:1", "source_type": "METRIC", "source": "mcp",
            "title": "rate", "content": "high", "attributes": {"service": arguments["incident"]["service_name"]}}]


async def test_discovery_filters_write_tools_and_validates_evidence() -> None:
    adapter = MCPObservabilityAdapter(FakeMCP())
    assert set(await adapter.discover()) == {"query_metrics"}
    result = await adapter.call("query_metrics", {"incident": {"service_name": "orders"}})
    assert result[0].evidence_id == "metric:1"
    with pytest.raises(PermissionError):
        await adapter.call("rollback_demo_deployment", {})


def test_unapproved_server_is_rejected() -> None:
    with pytest.raises(PermissionError):
        MCPObservabilityAdapter(FakeMCP(), server_name="internet", allowed_servers={"observability"})


async def test_internal_and_mcp_return_same_evidence_contract() -> None:
    incident = IncidentContext(incident_id=uuid4(), room_id=uuid4(), title="errors", severity="SEV1",
        service_name="orders", environment="staging")
    internal = await FixtureObservabilitySource().metrics(incident)
    mcp = await MCPObservabilityAdapter(FakeMCP()).call("query_metrics", {"incident": incident.model_dump(mode="json")})
    assert [item.source_type for item in internal] == [item.source_type for item in mcp]
