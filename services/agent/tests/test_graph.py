import asyncio
from uuid import uuid4

from app.graph import InvestigationGraph
from app.compression import ContextCompressionError
import pytest

from app.models import Diagnosis, IncidentContext, RunStatus, StartRunRequest
from app.repository import MemoryRunRepository
from app.reasoner import DeterministicReasoner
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


async def test_same_run_id_is_executed_only_once() -> None:
    release = asyncio.Event()

    class CountingGraph:
        calls = 0

        async def run(self, request):
            self.calls += 1
            await release.wait()
            return {"results": [], "diagnosis": Diagnosis(
                summary="done", root_cause_hypothesis="fixture", confidence=1,
                evidence_ids=[], recommended_action="none",
            )}

    graph = CountingGraph()
    runtime = AgentRuntime(graph, MemoryRunRepository())  # type: ignore[arg-type]
    request = StartRunRequest(incident=IncidentContext(
        incident_id=uuid4(), room_id=uuid4(), title="deduplicate run",
        severity="SEV3", service_name="order-service", environment="staging",
    ))
    first = asyncio.create_task(runtime.execute_and_wait(request))
    second = asyncio.create_task(runtime.execute_and_wait(request))
    await asyncio.sleep(0)
    release.set()
    await asyncio.gather(first, second)
    assert graph.calls == 1


async def test_graph_exposes_ledger_ids_and_rejects_unknown_citations() -> None:
    graph = InvestigationGraph(ToolRegistry(FixtureObservabilitySource(), RunbookSearch()))
    request = StartRunRequest(incident=IncidentContext(
        incident_id=uuid4(), room_id=uuid4(), title="order-service errors",
        severity="SEV1", service_name="order-service", environment="staging",
    ))
    state = await graph.run(request)
    assert state["evidence_ids"] == [item.evidence_id for item in state["evidence"]]
    assert state["evidence_ledger_version"] == "v1"
    assert state["conflicts"] == []
    assert state["shadow_context"].version == "v1"
    assert state["shadow_context"].estimated_tokens <= state["shadow_context"].budget.max_context_tokens

    class InvalidCitationReasoner(DeterministicReasoner):
        async def diagnose(self, incident, evidence, partial_agents, request=None):
            return Diagnosis(
                summary="invalid", root_cause_hypothesis="unknown", confidence=0.9,
                evidence_ids=["not-in-ledger"], recommended_action="none",
            )

    invalid_graph = InvestigationGraph(
        ToolRegistry(FixtureObservabilitySource(), RunbookSearch()), InvalidCitationReasoner()
    )
    invalid_request = request.model_copy(update={"run_id": uuid4()})
    with pytest.raises(ValueError, match="unknown evidence ids"):
        await invalid_graph.run(invalid_request)


async def test_graph_can_use_compressed_context_behind_feature_flag() -> None:
    graph = InvestigationGraph(
        ToolRegistry(FixtureObservabilitySource(), RunbookSearch()),
        context_compression_enabled=True,
    )
    request = StartRunRequest(incident=IncidentContext(
        incident_id=uuid4(), room_id=uuid4(), title="order-service errors",
        severity="SEV1", service_name="order-service", environment="staging",
    ))

    state = await graph.run(request)

    assert state["compression_report"] is not None
    assert state["compression_report"].fallback is False
    assert state["compressed_context"] is not None
    assert state["diagnosis"].evidence_ids


async def test_graph_falls_back_to_raw_evidence_when_compression_fails() -> None:
    class FailingCompressor:
        def compress(self, snapshot):
            raise ContextCompressionError("fixture compression failure")

    graph = InvestigationGraph(
        ToolRegistry(FixtureObservabilitySource(), RunbookSearch()),
        context_compression_enabled=True,
        compressor=FailingCompressor(),  # type: ignore[arg-type]
    )
    request = StartRunRequest(incident=IncidentContext(
        incident_id=uuid4(), room_id=uuid4(), title="order-service errors",
        severity="SEV1", service_name="order-service", environment="staging",
    ))

    state = await graph.run(request)

    assert state["compressed_context"] is None
    assert state["compression_report"].fallback is True
    assert state["diagnosis"].evidence_ids
