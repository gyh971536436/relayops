"""阶段 0：升级契约的序列化、边界和旧模型兼容测试。"""

from datetime import timedelta
from uuid import uuid4

import pytest
from pydantic import ValidationError

from app.models import (
    ActionProposal,
    Evidence,
    IncidentContext,
    InvestigationControlState,
    RunStatus,
    SpecialistRequest,
    SpecialistResult,
    StartRunRequest,
    SupervisorPlan,
    utcnow,
)


def incident() -> IncidentContext:
    """构造契约测试共用的最小 Incident。"""
    return IncidentContext(
        incident_id=uuid4(),
        room_id=uuid4(),
        title="order-service release errors",
        severity="SEV1",
        service_name="order-service",
        environment="staging",
        fault_type="release_regression",
    )


def test_supervisor_plan_round_trips_without_changing_legacy_request() -> None:
    """新计划契约可以序列化，旧 StartRunRequest 的默认值保持不变。"""
    plan = SupervisorPlan(
        plan_id="plan-1",
        skill_id="release_regression",
        skill_version="v1",
        hypotheses=["bad_release"],
        selected_specialists=["metrics", "logs", "change"],
        required_evidence_types=["metric", "deployment"],
        completion_conditions=["required evidence complete"],
    )
    restored = SupervisorPlan.model_validate_json(plan.model_dump_json())

    assert restored == plan
    request = StartRunRequest(incident=incident())
    assert request.limits.max_tool_calls == 12
    assert request.degradation_level == "NORMAL"


def test_specialist_request_and_result_preserve_evidence_contract() -> None:
    """专家输入输出只传结构化字段，并保留 Evidence 引用。"""
    evidence = Evidence(
        evidence_id="ev-1",
        source_type="METRIC",
        source="fixture",
        title="5xx rate",
        content="5xx rate increased from 0.3% to 8.7%",
        claim_key="http_5xx_rate",
        claim_value=0.087,
    )
    request = SpecialistRequest(
        run_id=uuid4(),
        incident=incident(),
        hypothesis_ids=["bad_release"],
        evidence_requirements=["metric"],
        allowed_tools=["query_metrics"],
        deadline_at=utcnow() + timedelta(seconds=10),
        trace_id="0123456789abcdef0123456789abcdef",
    )
    result = SpecialistResult(
        agent_name="metrics",
        status=RunStatus.SUCCEEDED,
        summary="release window has a sharp error increase",
        evidence=[evidence],
        tool_invocation_ids=["tool-1"],
        tool_calls_used=1,
        latency_ms=12,
    )

    assert SpecialistRequest.model_validate_json(request.model_dump_json()) == request
    assert SpecialistResult.model_validate_json(result.model_dump_json()).evidence[0].evidence_id == "ev-1"


def test_control_state_rejects_unknown_mode_and_limits_rounds() -> None:
    """控制面模式和轮次必须显式受限，避免配置拼写导致隐式分支。"""
    with pytest.raises(ValidationError):
        InvestigationControlState(thread_id="run-1", graph_version="v1", mode="shadow")
    with pytest.raises(ValidationError):
        InvestigationControlState(thread_id="run-1", graph_version="v1", max_rounds=11)


def test_action_proposal_requires_explicit_risk_and_hash_shape() -> None:
    """动作提案的风险等级和哈希字段不能接受任意字符串。"""
    proposal = ActionProposal(
        action_type="rollback",
        target="order-service",
        environment="staging",
        expires_at=utcnow() + timedelta(minutes=5),
        proposal_hash="a" * 64,
    )
    assert proposal.risk_level == "HIGH"

    with pytest.raises(ValidationError):
        ActionProposal(
            action_type="rollback",
            target="order-service",
            environment="staging",
            expires_at=utcnow(),
            risk_level="UNKNOWN",
        )

    with pytest.raises(ValidationError):
        ActionProposal(
            action_type="rollback",
            target="order-service",
            environment="staging",
            expires_at=utcnow(),
            proposal_hash="not-a-sha256",
        )
