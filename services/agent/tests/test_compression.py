from datetime import datetime, timezone
from uuid import uuid4

import pytest

from app.compression import ContextCompressor, context_items_to_evidence
from app.context_builder import ContextBuilder
from app.evidence import EvidenceLedger
from app.models import ContextBudget, Evidence, IncidentContext
from app.skills import SkillCatalog


def incident() -> IncidentContext:
    return IncidentContext(
        incident_id=uuid4(), room_id=uuid4(), title="release regression",
        severity="SEV1", service_name="order-service", environment="staging",
    )


def item(evidence_id: str, source_type: str, content: str, claim_key: str = "status", claim_value: str = "bad") -> Evidence:
    return Evidence(
        evidence_id=evidence_id, source_type=source_type, source="fixture://" + evidence_id,
        title="observation", content=content,
        observed_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
        attributes={"claim_key": claim_key, "claim_value": claim_value},
    )


def snapshot():
    metric = item("metric-1", "METRIC", "error rate is 35%")
    log = item("log-1", "LOG", "currency resolver failed " * 100)
    runbook = item("runbook-1", "RUNBOOK", "rollback guidance " * 100, "runbook", "known")
    ledger = EvidenceLedger([metric, log, runbook])
    manifest = SkillCatalog().get("release_regression")
    return ContextBuilder().build(
        incident=incident(), manifest=manifest, plan=["query_metrics", "query_logs"],
        evidence=ledger.snapshot(), conflicts=ledger.conflicts, missing_required_evidence=[],
        budget=ContextBudget(max_context_tokens=20_000, reserved_output_tokens=1_000,
            max_evidence_items=10, max_tool_calls=8, max_log_chars=20_000),
    )


def test_compressor_preserves_required_evidence_and_reduces_long_optional_text() -> None:
    original = snapshot()
    compressed, report = ContextCompressor().compress(original)

    assert report.required_evidence_retention == 1.0
    assert report.compressed_tokens <= report.original_tokens
    assert report.compressed_chars < report.original_chars
    assert {"metric-1", "log-1"}.issubset(set(report.retained_evidence_ids))
    assert compressed.items[0].raw_reference
    assert any("deterministic summary" in item.priority_reason for item in compressed.items)
    assert [item.evidence_id for item in context_items_to_evidence(compressed)] == report.retained_evidence_ids


def test_compressor_is_deterministic() -> None:
    compressor = ContextCompressor()
    first = compressor.compress(snapshot())
    second = compressor.compress(snapshot().model_copy(update={"incident": first[0].incident}))

    assert first[0].model_dump(mode="json") == second[0].model_dump(mode="json")
    assert first[1].model_dump(mode="json") == second[1].model_dump(mode="json")


def test_compressor_does_not_drop_conflicting_or_required_items() -> None:
    left = item("metric-1", "METRIC", "error rate 35%", "error_rate", 0.35)
    right = item("log-1", "LOG", "error rate 1%", "error_rate", 0.01)
    ledger = EvidenceLedger([left, right])
    manifest = SkillCatalog().get("generic_investigation")
    built = ContextBuilder().build(
        incident=incident(), manifest=manifest, plan=[], evidence=ledger.snapshot(), conflicts=ledger.conflicts,
        missing_required_evidence=[], budget=ContextBudget(max_context_tokens=256, reserved_output_tokens=64,
            max_evidence_items=2, max_tool_calls=2, max_log_chars=256),
    )
    compressed, report = ContextCompressor().compress(built)

    assert {"metric-1", "log-1"}.issubset({item.evidence_id for item in compressed.items})
    assert report.required_evidence_retention == 1.0


def test_required_evidence_is_never_sent_through_optional_compressor(monkeypatch: pytest.MonkeyPatch) -> None:
    original = snapshot()
    compressor = ContextCompressor()
    monkeypatch.setattr(compressor, "_compact_text", lambda content, limit=320: "")
    # Required items are never sent through _compact_text, so this remains safe.
    compressed, report = compressor.compress(original)
    assert report.required_evidence_retention == 1.0
    assert compressed.items
