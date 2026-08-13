from uuid import uuid4

from app.budget import context_budget
from app.context_builder import ContextBuilder
from app.models import ContextBudget, Evidence, IncidentContext
from app.skills import SkillCatalog


def incident() -> IncidentContext:
    return IncidentContext(
        incident_id=uuid4(), room_id=uuid4(), title="order-service release errors",
        severity="SEV1", service_name="order-service", environment="staging",
    )


def evidence(evidence_id: str, source_type: str, content: str, value: str) -> Evidence:
    return Evidence(
        evidence_id=evidence_id, source_type=source_type, source=f"fixture://{evidence_id}",
        title=f"{source_type} observation", content=content,
        attributes={"claim_key": "status", "claim_value": value},
    )


def test_context_builder_is_deterministic_and_prioritizes_required_evidence() -> None:
    manifest = SkillCatalog().get("release_regression")
    builder = ContextBuilder()
    items = [
        evidence("runbook-1", "RUNBOOK", "rollback guidance", "known"),
        evidence("deploy-1", "DEPLOYMENT", "v42 reached 100%", "v42"),
        evidence("metric-1", "METRIC", "error rate is high", "bad"),
        evidence("log-1", "LOG", "currency resolver failed", "bad"),
    ]
    budget = ContextBudget(max_context_tokens=8_000, reserved_output_tokens=1_000,
        max_evidence_items=10, max_tool_calls=8, max_log_chars=1_000)

    first = builder.build(incident=incident(), manifest=manifest, plan=["query_metrics", "query_logs"],
        evidence=items, conflicts=[], missing_required_evidence=[], budget=budget)
    second = builder.build(incident=first.incident, manifest=manifest, plan=["query_metrics", "query_logs"],
        evidence=items, conflicts=[], missing_required_evidence=[], budget=budget)

    assert first.model_dump(mode="json") == second.model_dump(mode="json")
    assert [item.evidence_id for item in first.items] == ["deploy-1", "log-1", "metric-1", "runbook-1"]
    assert all(item.required for item in first.items if item.source_type.lower() in {"metric", "log", "deployment"})
    assert first.overflow is False
    assert first.estimated_tokens <= budget.max_context_tokens
    assert first.usage.evidence_items == len(first.items)
    assert first.usage.omitted_evidence_items == 0


def test_context_builder_keeps_required_evidence_and_reports_overflow() -> None:
    manifest = SkillCatalog().get("release_regression")
    required = evidence("metric-1", "METRIC", "x" * 2_000, "bad")
    optional = evidence("runbook-1", "RUNBOOK", "optional guidance", "known")
    snapshot = ContextBuilder().build(
        incident=incident(), manifest=manifest, plan=[], evidence=[optional, required],
        conflicts=[], missing_required_evidence=[],
        budget=ContextBudget(max_context_tokens=256, reserved_output_tokens=64,
            max_evidence_items=1, max_tool_calls=1, max_log_chars=256),
    )

    assert "metric-1" in {item.evidence_id for item in snapshot.items}
    assert "runbook-1" in snapshot.omitted_evidence_ids
    assert snapshot.overflow is True
    assert snapshot.overflow_reasons


def test_context_builder_keeps_conflict_evidence_even_when_optional_items_are_omitted() -> None:
    manifest = SkillCatalog().get("generic_investigation")
    left = evidence("metric-1", "METRIC", "error rate 35%", "35%")
    right = evidence("metric-2", "METRIC", "error rate 1%", "1%")
    optional = evidence("runbook-1", "RUNBOOK", "a very long runbook", "known").model_copy(
        update={"attributes": {"claim_key": "runbook_status", "claim_value": "known"}}
    )
    from app.evidence import EvidenceLedger

    ledger = EvidenceLedger([left, right, optional])
    snapshot = ContextBuilder().build(
        incident=incident(), manifest=manifest, plan=[], evidence=ledger.snapshot(),
        conflicts=ledger.conflicts, missing_required_evidence=[],
        budget=ContextBudget(max_context_tokens=256, reserved_output_tokens=64,
            max_evidence_items=2, max_tool_calls=1, max_log_chars=256),
    )

    ids = {item.evidence_id for item in snapshot.items}
    assert {"metric-1", "metric-2"}.issubset(ids)
    assert "runbook-1" in snapshot.omitted_evidence_ids


def test_context_budget_uses_the_stricter_request_and_skill_limits() -> None:
    from app.models import RunLimits

    budget = context_budget(RunLimits(max_context_tokens=2_000, max_tool_calls=4), skill_token_budget=1_000, skill_max_tool_calls=2)
    assert budget.max_context_tokens == 1_000
    assert budget.max_tool_calls == 2
