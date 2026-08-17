"""阶段 4 LangGraph 的恢复、预算、冲突和审批中断测试。"""

from uuid import uuid4

import pytest

from app.dynamic_graph import DynamicInvestigationGraph
from app.graph import InvestigationGraph
from app.langgraph_checkpoint import SQLiteCheckpointSaver
from app.models import Evidence, IncidentContext, StartRunRequest
from app.reasoner import DeterministicReasoner
from app.tools import FixtureObservabilitySource, RunbookSearch, ToolRegistry


def request(*, max_calls: int = 12) -> StartRunRequest:
    return StartRunRequest(
        incident=IncidentContext(
            incident_id=uuid4(), room_id=uuid4(), title="order-service release errors",
            severity="SEV1", service_name="order-service", environment="staging",
            fault_type="release_regression",
        ),
        limits={"max_tool_calls": max_calls},
    )


def legacy(source=None) -> InvestigationGraph:
    return InvestigationGraph(
        ToolRegistry(source or FixtureObservabilitySource(), RunbookSearch()),
        DeterministicReasoner(),
    )


async def test_dynamic_state_is_compact_and_diagnosis_cites_ledger(tmp_path) -> None:
    saver = SQLiteCheckpointSaver(tmp_path / "graph.sqlite3")
    graph = DynamicInvestigationGraph(legacy(), saver)
    result = await graph.run(request(), mode="shadow")

    assert result.checkpoint_id
    assert result.control["terminal_state"] == "DIAGNOSED"
    assert result.control["round"] == 1
    assert "content" not in str(result.control).lower()
    assert set(result.artifact.diagnosis.evidence_ids) <= set(result.control["evidence_ids"])
    await saver.close()


async def test_sqlite_checkpoint_resumes_after_node_boundary_without_repeating_specialists(tmp_path) -> None:
    path = tmp_path / "resume.sqlite3"
    first_saver = SQLiteCheckpointSaver(path)
    first = DynamicInvestigationGraph(legacy(), first_saver, interrupt_after=["parallel_specialists"])
    started = await first.run(request(), mode="shadow")
    assert started.control["node"] == "parallel_specialists"
    assert started.control["round"] == 1
    thread_id = started.thread_id
    await first_saver.close()

    second_saver = SQLiteCheckpointSaver(path)
    second = DynamicInvestigationGraph(legacy(), second_saver)
    resumed = await second.resume(thread_id)
    assert resumed.control["terminal_state"] == "DIAGNOSED"
    assert resumed.control["round"] == 1
    await second_saver.close()


class MissingDeploymentSource(FixtureObservabilitySource):
    async def deployments(self, incident):
        return []


async def test_gap_replan_is_bounded_by_rounds_and_tool_budget(tmp_path) -> None:
    saver = SQLiteCheckpointSaver(tmp_path / "bounded.sqlite3")
    graph = DynamicInvestigationGraph(legacy(MissingDeploymentSource()), saver, max_rounds=2)
    result = await graph.run(request(max_calls=8), mode="shadow")
    # deployment 专家已经在第一轮被调用；补查不能重复相同参数，因此立即提前停止。
    assert result.control["round"] == 1
    assert result.control["terminal_state"] == "ABSTAIN"
    assert result.artifact.diagnosis.confidence <= 0.5
    assert result.artifact.diagnosis.abstain_reason == "no_specialist_for_missing_evidence"
    assert result.control["tool_calls_used"] <= 8
    await saver.close()


async def test_replan_only_adds_missing_specialist_and_collects_new_evidence(tmp_path) -> None:
    saver = SQLiteCheckpointSaver(tmp_path / "replan.sqlite3")
    investigation = legacy()
    manifest = investigation.catalog.get("generic_investigation").model_copy(update={
        "required_evidence_types": ["metric", "log", "topology"],
        "allowed_tools": ["query_metrics", "query_logs", "query_topology"],
        "max_tool_calls": 6,
    })
    investigation.catalog.manifests["generic_investigation"] = manifest
    graph = DynamicInvestigationGraph(investigation, saver, max_rounds=3)
    result = await graph.run(
        StartRunRequest(incident=IncidentContext(
            incident_id=uuid4(), room_id=uuid4(), title="latency anomaly",
            severity="SEV2", service_name="order-service", environment="staging",
        )),
        mode="shadow",
    )
    assert result.control["round"] == 2
    assert result.control["tool_calls_used"] == 3
    assert any(item.source_type == "TOPOLOGY" for item in result.artifact.evidence)
    assert len(result.control["called_tool_keys"]) == 3
    await saver.close()


class ConflictingSource(FixtureObservabilitySource):
    async def metrics(self, incident):
        return [Evidence(
            evidence_id="metric-conflict", source_type="METRIC", source="fixture",
            title="error rate", content="error rate 30%",
            attributes={"claim_key": "error_rate", "claim_value": 0.30},
        )]

    async def logs(self, incident):
        return [Evidence(
            evidence_id="log-conflict", source_type="LOG", source="fixture",
            title="error rate", content="error rate 1%",
            attributes={"claim_key": "error_rate", "claim_value": 0.01},
        )]


async def test_unresolved_conflict_abstains_instead_of_overwriting_evidence(tmp_path) -> None:
    saver = SQLiteCheckpointSaver(tmp_path / "conflict.sqlite3")
    graph = DynamicInvestigationGraph(legacy(ConflictingSource()), saver, max_rounds=1)
    result = await graph.run(request(), mode="shadow")
    assert result.control["conflict_ids"]
    assert result.control["terminal_state"] == "ABSTAIN"
    assert result.artifact.diagnosis.confidence <= 0.4
    assert {"metric-conflict", "log-conflict"} <= set(result.control["evidence_ids"])
    await saver.close()


async def test_primary_graph_interrupt_survives_process_restart_and_resumes_approval(tmp_path) -> None:
    path = tmp_path / "approval.sqlite3"
    first_saver = SQLiteCheckpointSaver(path)
    first = DynamicInvestigationGraph(legacy(), first_saver)
    paused = await first.run(request(), mode="primary")
    assert paused.control.get("__interrupt__")
    thread_id = paused.thread_id
    await first_saver.close()

    second_saver = SQLiteCheckpointSaver(path)
    second = DynamicInvestigationGraph(legacy(), second_saver)
    resumed = await second.resume(thread_id, {"approved": True, "approval_id": "approval-1"})
    assert resumed.control["terminal_state"] == "APPROVED"
    assert resumed.control["approval"]["approval_id"] == "approval-1"
    await second_saver.close()


async def test_primary_graph_rejects_approval_for_tampered_proposal(tmp_path) -> None:
    saver = SQLiteCheckpointSaver(tmp_path / "approval-hash.sqlite3")
    graph = DynamicInvestigationGraph(legacy(), saver)
    paused = await graph.run(request(), mode="primary")
    with pytest.raises(ValueError, match="proposal hash"):
        await graph.resume(paused.thread_id, {"approval_id": "approval-1", "approved": True, "proposal_hash": "0" * 64})
    await saver.close()


async def test_primary_core_approval_mode_keeps_core_as_approval_authority(tmp_path) -> None:
    saver = SQLiteCheckpointSaver(tmp_path / "core-approval.sqlite3")
    graph = DynamicInvestigationGraph(legacy(), saver)
    result = await graph.run(request(), mode="primary", approval_mode="core")

    assert not result.control.get("__interrupt__")
    assert result.control["node"] == "complete"
    assert result.control["requires_approval"] is True
    await saver.close()


async def test_primary_graph_resumes_after_worker_restart_without_repeating_specialists(tmp_path) -> None:
    path = tmp_path / "primary-resume.sqlite3"
    first_saver = SQLiteCheckpointSaver(path)
    first = DynamicInvestigationGraph(legacy(), first_saver, interrupt_after=["parallel_specialists"])
    run_request = request()
    paused = await first.run(run_request, mode="primary", approval_mode="core")
    assert paused.control["node"] == "parallel_specialists"
    await first_saver.close()

    second_saver = SQLiteCheckpointSaver(path)
    second = DynamicInvestigationGraph(legacy(), second_saver)
    resumed = await second.run(run_request, mode="primary", approval_mode="core", resume_existing=True)
    assert resumed.control["terminal_state"] == "DIAGNOSED"
    assert resumed.control["round"] == 1
    await second_saver.close()
