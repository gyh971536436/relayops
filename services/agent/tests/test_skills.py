from uuid import uuid4

import pytest

from app.models import Evidence, IncidentContext, InvestigationResult
from app.skills import DeterministicSkillRouter, ModelSkillRouter, SkillCatalog, aggregate_evidence, missing_required


def incident(title: str, fault_type=None) -> IncidentContext:
    return IncidentContext(incident_id=uuid4(), room_id=uuid4(), title=title, severity="SEV2",
        service_name="orders", environment="staging", fault_type=fault_type)


def test_three_skills_and_generic_fallback_route_deterministically() -> None:
    catalog = SkillCatalog()
    router = DeterministicSkillRouter()
    assert router.select(incident("release errors", "release_regression"), catalog).skill_id == "release_regression"
    assert router.select(incident("pool exhausted"), catalog).skill_id == "database_pool_saturation"
    assert router.select(incident("downstream failed"), catalog).skill_id == "dependency_failure"
    assert router.select(incident("unknown symptom"), catalog).skill_id == "generic_investigation"
    assert ModelSkillRouter().validate_selection("invented_skill", "model said so", .99, catalog).skill_id == "generic_investigation"


def test_conflicts_are_preserved_and_required_evidence_is_checked() -> None:
    left = Evidence(evidence_id="a", source_type="METRIC", source="a", title="rate", content="35%", attributes={"claim_key": "rate", "claim_value": .35})
    right = Evidence(evidence_id="b", source_type="LOG", source="b", title="rate", content="1%", attributes={"claim_key": "rate", "claim_value": .01})
    result = InvestigationResult(agent="test", summary="conflict", confidence=.5, evidence=[left, right])
    evidence, conflicts = aggregate_evidence([result])
    assert len(evidence) == 2 and len(conflicts) == 1
    assert missing_required(SkillCatalog().get("release_regression"), evidence) == ["deployment"]
