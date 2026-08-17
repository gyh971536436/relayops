"""阶段 4 Gap Analyzer 的确定性终止和预算测试。"""

from datetime import timedelta

from app.gap import GapAnalyzer, GapInputs
from app.models import utcnow


def inputs(**overrides):
    value = {
        "required_evidence": ("metric", "log"),
        "present_evidence": ("metric",),
        "previous_missing_evidence": ("metric", "log"),
        "conflict_ids": (),
        "new_evidence_count": 1,
        "candidate_specialists": ("logs",),
        "round": 1,
        "max_rounds": 3,
        "tool_calls_used": 1,
        "max_tool_calls": 8,
        "token_usage": 100,
        "token_budget": 4_000,
        "deadline_at": utcnow() + timedelta(seconds=10),
    }
    value.update(overrides)
    return GapInputs(**value)


def test_gap_analyzer_allows_only_progressing_replan() -> None:
    result = GapAnalyzer().analyze(inputs())
    assert result.can_replan is True
    assert result.missing_set_shrunk is True
    assert result.stop_reason is None


def test_gap_analyzer_stops_when_no_new_evidence_or_candidate() -> None:
    result = GapAnalyzer().analyze(inputs(new_evidence_count=0, candidate_specialists=()))
    assert result.can_replan is False
    assert result.stop_reason == "no_specialist_for_missing_evidence"


def test_gap_analyzer_stops_on_conflict_and_budget() -> None:
    conflict = GapAnalyzer().analyze(inputs(conflict_ids=("conflict:1",)))
    assert conflict.stop_reason == "unresolved_conflict"
    exhausted = GapAnalyzer().analyze(inputs(tool_calls_used=8))
    assert exhausted.stop_reason == "budget_exhausted"
