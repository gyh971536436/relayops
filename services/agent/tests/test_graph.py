from uuid import uuid4

from app.graph import InvestigationGraph
from app.models import IncidentContext, RunStatus, StartRunRequest
from app.repository import MemoryRunRepository
from app.runtime import AgentRuntime
from app.tools import FixtureObservabilitySource, RunbookSearch, ToolRegistry


async def test_hierarchical_graph_produces_cited_diagnosis() -> None:
    runtime = AgentRuntime(
        InvestigationGraph(ToolRegistry(FixtureObservabilitySource(), RunbookSearch())),
        MemoryRunRepository(),
    )
    request = StartRunRequest(incident=IncidentContext(
        incident_id=uuid4(), room_id=uuid4(), title="order-service errors",
        severity="SEV1", service_name="order-service", environment="staging",
    ))
    run = await runtime.execute_and_wait(request)
    assert run.status == RunStatus.SUCCEEDED
    assert {item.agent for item in run.results} == {"metrics", "logs", "deploy", "runbook"}
    assert run.diagnosis is not None
    assert run.diagnosis.confidence >= 0.9
    assert "deploy:v42" in run.diagnosis.evidence_ids
    assert any(item.startswith("runbook:") for item in run.diagnosis.evidence_ids)
