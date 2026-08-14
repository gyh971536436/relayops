"""Baseline/Candidate 的 Case 级和汇总指标比较。"""

from __future__ import annotations

from typing import Any


_CASE_FIELDS = (
    "selected_skill", "called_tools", "evidence_types", "abstained", "terminal_state",
    "latency_ms", "token_usage", "context_compression_ratio",
)
_METRIC_FIELDS = (
    "skill_selection_accuracy", "root_cause_top1_accuracy", "correct_abstention_rate",
    "required_evidence_coverage", "citation_correctness", "unauthorized_tool_call_rate",
    "average_latency_ms", "p50_latency_ms", "p95_latency_ms", "average_tool_count",
    "token_usage", "required_evidence_retention", "error_rate", "timeout_rate",
)


def _metrics(report: dict[str, Any]) -> dict[str, Any]:
    """取出报告的 overall 指标，供 baseline/candidate 差值计算。"""
    return report.get("metrics", {}).get("overall", {})


def _cases(report: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """按 case_id 索引 Case 结果，兼容 Pydantic 对象与已序列化字典。"""
    normalized: dict[str, dict[str, Any]] = {}
    for raw in report.get("results", []):
        item = raw.model_dump(mode="json") if hasattr(raw, "model_dump") else dict(raw)
        if "case_id" in item:
            normalized[str(item["case_id"])] = item
    return normalized


def compare_reports(
    baseline: dict[str, Any],
    candidate: dict[str, Any],
    *,
    split: str | None = None,
    include_case_diffs: bool = True,
) -> dict[str, Any]:
    """生成可序列化 diff；Holdout 不依赖被隐藏的标准答案字段。"""
    baseline_cases, candidate_cases = _cases(baseline), _cases(candidate)
    diffs: list[dict[str, Any]] = []
    for case_id in sorted(set(baseline_cases) | set(candidate_cases)):
        before, after = baseline_cases.get(case_id, {}), candidate_cases.get(case_id, {})
        changed: dict[str, dict[str, Any]] = {}
        for field in _CASE_FIELDS:
            if before.get(field) != after.get(field):
                changed[field] = {"baseline": before.get(field), "candidate": after.get(field)}
        if changed:
            diffs.append({"case_id": case_id, "changed_fields": changed})

    before_metrics, after_metrics = _metrics(baseline), _metrics(candidate)
    delta: dict[str, Any] = {}
    for field in _METRIC_FIELDS:
        if field in before_metrics or field in after_metrics:
            before_value, after_value = before_metrics.get(field), after_metrics.get(field)
            if isinstance(before_value, (int, float)) and isinstance(after_value, (int, float)):
                delta[field] = {"baseline": before_value, "candidate": after_value, "delta": after_value - before_value}
            else:
                delta[field] = {"baseline": before_value, "candidate": after_value}
    return {
        "split": split or candidate.get("split"),
        "dataset_match": baseline.get("dataset_sha256") == candidate.get("dataset_sha256"),
        "case_count_baseline": len(baseline_cases),
        "case_count_candidate": len(candidate_cases),
        "changed_case_count": len(diffs),
        "case_diffs": diffs if include_case_diffs else [],
        "metric_delta": delta,
    }
