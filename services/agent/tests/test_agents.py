from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from app.agents.metrics import MetricsSpecialist
from app.governance import InvocationContext
from app.graph import InvestigationGraph
from app.harness import AgentHarness
from app.models import IncidentContext, RunStatus, SpecialistRequest, StageState, StartRunRequest
from app.reasoner import DeterministicReasoner
from app.tools import FixtureObservabilitySource, RunbookSearch, ToolRegistry


def request(fault_type: str | None, *, labels: dict[str, str] | None = None) -> StartRunRequest:
    title = "errors after deployment" if fault_type == "release_regression" else "downstream dependency timeout"
    return StartRunRequest(incident=IncidentContext(
        incident_id=uuid4(), room_id=uuid4(), title=title,
        severity="SEV2", service_name="order-service", environment="staging",
        fault_type=fault_type, labels=labels or {},
    ))


async def run_investigation(source: FixtureObservabilitySource, run_request: StartRunRequest):
    graph = InvestigationGraph(ToolRegistry(source, RunbookSearch()))
    state = await graph.run_stage("PLAN", StageState(request=run_request), callback_url="", callback_token="")
    return await graph.run_stage("INVESTIGATE", state, callback_url="", callback_token="")


async def test_supervisor_routes_dependency_to_topology_and_reduces_calls() -> None:
    state = await run_investigation(FixtureObservabilitySource(), request("dependency_failure"))

    assert state.supervisor_plan is not None
    assert state.supervisor_plan.selected_specialists == ["metrics", "logs", "topology"]
    assert state.tool_calls_used == 3
    assert {item.agent for item in state.results} == {"metrics", "logs", "topology"}
    assert any(evidence.source_type == "TOPOLOGY" for result in state.results for evidence in result.evidence)


async def test_specialist_results_keep_deterministic_order_when_sources_finish_out_of_order() -> None:
    class SlowSource(FixtureObservabilitySource):
        async def metrics(self, incident):
            await asyncio.sleep(0.02)
            return await super().metrics(incident)

        async def logs(self, incident):
            await asyncio.sleep(0)
            return await super().logs(incident)

    state = await run_investigation(SlowSource(), request("release_regression"))
    assert [item.agent for item in state.results] == ["metrics", "logs", "deploy"]


async def test_one_specialist_failure_returns_partial_without_canceling_peers() -> None:
    class BrokenLogs(FixtureObservabilitySource):
        async def logs(self, incident):
            raise TimeoutError("logs backend timeout")

    state = await run_investigation(BrokenLogs(), request("release_regression"))
    partial = next(item for item in state.results if item.agent == "logs")
    assert partial.status == RunStatus.PARTIAL
    assert {item.agent for item in state.results} == {"metrics", "logs", "deploy"}
    assert any(item.agent == "metrics" and item.status == RunStatus.SUCCEEDED for item in state.results)


async def test_topology_fixture_covers_cascade_noise_and_incomplete_paths() -> None:
    source = FixtureObservabilitySource()
    cascade = await source.topology(request("dependency_failure", labels={"topology_case": "cascade"}).incident)
    noise = await source.topology(request("dependency_failure", labels={"topology_case": "noise"}).incident)
    incomplete = await source.topology(request("dependency_failure", labels={"topology_case": "incomplete"}).incident)
    assert len(cascade) == 2
    assert len(noise) == 2
    assert incomplete == []
    assert cascade[0].attributes["source_service"] == "order-service"


async def test_specialist_cannot_expand_its_scoped_tool_allow_list() -> None:
    run_request = request("dependency_failure")
    graph = InvestigationGraph(ToolRegistry(FixtureObservabilitySource(), RunbookSearch()))
    context = InvocationContext(
        run_id=run_request.run_id,
        task_id=None,
        skill_id="dependency_failure",
        skill_version="1.0.0",
        allowed_tools=frozenset({"query_metrics"}),
        deadline_at=datetime.now(timezone.utc) + timedelta(seconds=10),
        max_tool_calls=2,
        token_budget=1000,
        service_name=run_request.incident.service_name,
        environment=run_request.incident.environment,
        trace_id=str(run_request.run_id).replace("-", ""),
    )
    specialist_request = SpecialistRequest(
        run_id=run_request.run_id,
        incident=run_request.incident,
        deadline_at=datetime.now(timezone.utc) + timedelta(seconds=10),
        allowed_tools=["query_logs"],
    )
    result = await MetricsSpecialist().run(
        specialist_request,
        root_request=run_request,
        harness=graph.harness,
        context=context,
        reasoner=DeterministicReasoner(),
    )
    assert result.status == RunStatus.PARTIAL
    assert result.error_code == "SPECIALIST_TOOL_NOT_ALLOWED"
