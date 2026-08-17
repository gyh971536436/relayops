"""确定性证据缺口分析与有界重规划决策。"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

from pydantic import BaseModel, Field


class GapAnalysis(BaseModel):
    """Gap Analyzer 的公开结果，不包含模型私有思维链。"""

    sufficient: bool
    missing_evidence: list[str] = Field(default_factory=list)
    conflict_ids: list[str] = Field(default_factory=list)
    can_replan: bool = False
    new_evidence_count: int = Field(default=0, ge=0)
    missing_set_shrunk: bool = False
    candidate_specialists: list[str] = Field(default_factory=list)
    stop_reason: str | None = None


@dataclass(frozen=True)
class GapInputs:
    """Gap Analyzer 所需的有限输入，调用方必须显式提供预算和进度。"""

    required_evidence: tuple[str, ...]
    present_evidence: tuple[str, ...]
    previous_missing_evidence: tuple[str, ...]
    conflict_ids: tuple[str, ...]
    new_evidence_count: int
    candidate_specialists: tuple[str, ...]
    round: int
    max_rounds: int
    tool_calls_used: int
    max_tool_calls: int
    token_usage: int
    token_budget: int
    deadline_at: datetime


class GapAnalyzer:
    """用固定规则决定继续、补查还是停止，禁止 LLM 改写终止条件。"""

    def analyze(self, inputs: GapInputs) -> GapAnalysis:
        """根据证据、冲突、进度和预算产出可审计的 GapAnalysis。"""
        required = {item.lower() for item in inputs.required_evidence}
        present = {item.lower() for item in inputs.present_evidence}
        missing = sorted(required - present)
        previous = {item.lower() for item in inputs.previous_missing_evidence}
        missing_set_shrunk = bool(previous) and len(set(missing)) < len(previous)
        conflicts = sorted(set(inputs.conflict_ids))
        if not missing and not conflicts:
            return GapAnalysis(
                sufficient=True,
                new_evidence_count=max(0, inputs.new_evidence_count),
                missing_set_shrunk=missing_set_shrunk,
                candidate_specialists=list(inputs.candidate_specialists),
            )
        if conflicts:
            return GapAnalysis(
                sufficient=False,
                missing_evidence=missing,
                conflict_ids=conflicts,
                new_evidence_count=max(0, inputs.new_evidence_count),
                missing_set_shrunk=missing_set_shrunk,
                candidate_specialists=list(inputs.candidate_specialists),
                stop_reason="unresolved_conflict",
            )
        now = datetime.now(timezone.utc)
        deadline = inputs.deadline_at if inputs.deadline_at.tzinfo else inputs.deadline_at.replace(tzinfo=timezone.utc)
        budget_exhausted = (
            inputs.round >= inputs.max_rounds
            or inputs.tool_calls_used >= inputs.max_tool_calls
            or inputs.token_usage >= inputs.token_budget
            or now >= deadline
        )
        if budget_exhausted:
            return GapAnalysis(
                sufficient=False,
                missing_evidence=missing,
                new_evidence_count=max(0, inputs.new_evidence_count),
                missing_set_shrunk=missing_set_shrunk,
                candidate_specialists=list(inputs.candidate_specialists),
                stop_reason="budget_exhausted",
            )
        if not inputs.candidate_specialists:
            reason = "no_specialist_for_missing_evidence"
        elif inputs.new_evidence_count <= 0:
            reason = "no_new_evidence"
        elif not missing_set_shrunk:
            reason = "missing_set_not_reduced"
        else:
            return GapAnalysis(
                sufficient=False,
                missing_evidence=missing,
                new_evidence_count=inputs.new_evidence_count,
                missing_set_shrunk=True,
                candidate_specialists=list(inputs.candidate_specialists),
                can_replan=True,
            )
        return GapAnalysis(
            sufficient=False,
            missing_evidence=missing,
            new_evidence_count=max(0, inputs.new_evidence_count),
            missing_set_shrunk=missing_set_shrunk,
            candidate_specialists=list(inputs.candidate_specialists),
            stop_reason=reason,
        )
