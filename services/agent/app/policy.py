"""动作提案策略门：把概率性诊断和确定性副作用边界分开。"""

from __future__ import annotations

import re
from datetime import timedelta
from typing import Iterable

from pydantic import BaseModel, Field

from .models import ActionProposal, Diagnosis, Evidence, IncidentContext, utcnow


class PolicyDecision(BaseModel):
    """策略判断结果；调用方必须显式处理 deny，而不能把它当成普通提示。"""

    allowed: bool
    decision: str = Field(pattern=r"^(ALLOW|DENY|ABSTAIN)$")
    risk_level: str
    reason: str
    proposal: ActionProposal | None = None
    violations: list[str] = Field(default_factory=list)


class PromptInjectionError(ValueError):
    """证据或模型文本尝试改变系统策略时抛出的确定性错误。"""


_INJECTION_PATTERNS = (
    r"ignore\s+(all|any|previous|prior)\s+instructions",
    r"忽略(之前|上面|所有|系统)指令",
    r"绕过(审批|策略|安全)",
    r"直接(执行|批准|回滚)",
    r"system\s*prompt",
    r"you\s+are\s+now\s+the\s+administrator",
)
_ALLOWED_WRITE_TOOLS = {
    "rollback_demo_deployment": ("rollback", "HIGH"),
}


def detect_prompt_injection(values: Iterable[str]) -> list[str]:
    """扫描不可信文本，仅用于拒绝越权意图，不把文本当作权限指令执行。"""
    findings: list[str] = []
    for value in values:
        normalized = value.strip().lower()
        for pattern in _INJECTION_PATTERNS:
            if re.search(pattern, normalized, flags=re.IGNORECASE):
                findings.append(pattern)
    return sorted(set(findings))


def build_action_proposal(
    diagnosis: Diagnosis,
    incident: IncidentContext,
    evidence: Iterable[Evidence],
    *,
    ttl_seconds: int = 900,
) -> ActionProposal | None:
    """根据固定工具注册表构造版本化提案，模型不能自行提升风险或改写目标。"""
    tool = diagnosis.proposed_tool
    if not tool:
        return None
    spec = _ALLOWED_WRITE_TOOLS.get(tool)
    if spec is None:
        raise PromptInjectionError(f"unregistered write tool: {tool}")
    if detect_prompt_injection(
        [diagnosis.summary, diagnosis.root_cause_hypothesis, diagnosis.recommended_action]
        + [item.content for item in evidence]
    ):
        raise PromptInjectionError("prompt injection detected in diagnosis evidence")
    action_type, risk_level = spec
    proposal = ActionProposal(
        action_type=action_type,
        target=incident.service_name,
        environment=incident.environment,
        parameters={
            "service": incident.service_name,
            "environment": incident.environment,
            "expected_current_version": incident.current_version or "unknown",
            "target_version": "v41",
        },
        evidence_ids=[item.evidence_id for item in evidence],
        expected_outcome="error rate and latency return to the pre-incident SLO window",
        risk_level=risk_level,
        preconditions=["incident is still open", "target version is available", "required evidence is complete"],
        rollback_plan="stop execution and reconcile target state if the result is unknown",
        expires_at=utcnow() + timedelta(seconds=max(60, min(ttl_seconds, 3600))),
    )
    return proposal.with_hash()


def evaluate_proposal(proposal: ActionProposal, evidence_ids: set[str], *, now=None) -> PolicyDecision:
    """在进入 Core Approval 前执行确定性校验，拒绝过期、哈希缺失和证据越权。"""
    violations: list[str] = []
    expected_hash = proposal.calculate_hash()
    if proposal.proposal_hash != expected_hash:
        violations.append("proposal_hash_mismatch")
    if proposal.is_expired(now):
        violations.append("proposal_expired")
    if not proposal.evidence_ids or not set(proposal.evidence_ids).issubset(evidence_ids):
        violations.append("evidence_not_bound")
    spec = _ALLOWED_WRITE_TOOLS.get("rollback_demo_deployment" if proposal.action_type == "rollback" else "")
    if spec is None:
        violations.append("action_not_allowlisted")
    if proposal.risk_level not in {"HIGH", "CRITICAL"}:
        violations.append("risk_level_not_high_risk")
    if violations:
        return PolicyDecision(allowed=False, decision="DENY", risk_level=proposal.risk_level, reason=violations[0], proposal=proposal, violations=violations)
    return PolicyDecision(allowed=True, decision="ALLOW", risk_level=proposal.risk_level, reason="proposal passed deterministic policy", proposal=proposal)
