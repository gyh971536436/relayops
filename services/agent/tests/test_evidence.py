from app.evidence import EvidenceLedger
from app.models import Evidence, EvidenceConflict


def evidence(
    evidence_id: str,
    content: str,
    *,
    source_type: str = "METRIC",
    claim_value=None,
    attributes: dict | None = None,
) -> Evidence:
    return Evidence(
        evidence_id=evidence_id,
        source_type=source_type,
        source="fixture://test",
        title="test evidence",
        content=content,
        attributes=attributes or {"claim_key": "error_rate", "claim_value": claim_value},
    )


def test_ledger_normalizes_legacy_attributes_and_keeps_raw_reference() -> None:
    ledger = EvidenceLedger([evidence("e1", "error rate is 35%", claim_value=0.35)])

    item = ledger.snapshot()[0]
    assert item.claim_key == "error_rate"
    assert item.claim_value == 0.35
    assert item.raw_reference == "fixture://test"
    assert item.content_sha256 is not None
    assert ledger.validate_citations(["e1"]) == []
    assert ledger.validate_citations(["e1", "missing"]) == ["missing"]


def test_ledger_deduplicates_same_content_deterministically() -> None:
    first = evidence("e1", "same observation", attributes={"claim_key": "status", "claim_value": "bad"})
    duplicate = evidence("e2", "same observation", attributes={"claim_key": "status", "claim_value": "bad"})
    duplicate = duplicate.model_copy(update={"supports": ["release_regression"]})

    ledger = EvidenceLedger([first, duplicate])

    assert [item.evidence_id for item in ledger.snapshot()] == ["e1"]
    assert ledger.snapshot()[0].supports == ["release_regression"]
    assert ledger.conflicts == []


def test_ledger_preserves_conflicting_claims_and_generates_stable_conflict_id() -> None:
    left = evidence("metric-1", "error rate is 35%", claim_value=0.35, source_type="METRIC")
    right = evidence("log-1", "error rate is 1%", claim_value=0.01, source_type="LOG")

    ledger = EvidenceLedger([left, right])

    assert len(ledger.snapshot()) == 2
    assert len(ledger.conflicts) == 1
    conflict: EvidenceConflict = ledger.conflicts[0]
    assert conflict.conflict_key == "error_rate"
    assert conflict.evidence_ids == ["log-1", "metric-1"]
    assert conflict.source_types == ["LOG", "METRIC"]
    rebuilt = EvidenceLedger([left, right])
    assert ledger.conflict_ids() == rebuilt.conflict_ids()
    assert ledger.conflict_ids()[0].startswith("conflict:")


def test_ledger_can_find_claims_without_losing_both_sides() -> None:
    ledger = EvidenceLedger([
        evidence("e1", "v1", claim_value="v1"),
        evidence("e2", "v2", claim_value="v2"),
        evidence("e3", "other", attributes={"claim_key": "version", "claim_value": "v42"}),
    ])

    assert [item.evidence_id for item in ledger.find_by_claim("error_rate")] == ["e1", "e2"]
    assert [item.evidence_id for item in ledger.find_by_claim("version")] == ["e3"]


def test_ledger_rejects_same_id_with_different_content() -> None:
    ledger = EvidenceLedger([evidence("same-id", "first", attributes={"claim_key": "status", "claim_value": "bad"})])

    try:
        ledger.add(evidence("same-id", "second", attributes={"claim_key": "status", "claim_value": "good"}))
    except ValueError as exc:
        assert "multiple content hashes" in str(exc)
    else:
        raise AssertionError("same evidence_id must not identify different content")
