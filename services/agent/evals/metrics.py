"""确定性 Agent Case 和证据质量的评测指标。"""

from __future__ import annotations

from collections import defaultdict
from typing import Any

from .schema import CaseResult


def calculate(results: list[CaseResult]) -> dict[str, Any]:
    if not results:
        raise ValueError("evaluation requires at least one result")
    totals = defaultdict(float)
    categories: dict[str, list[CaseResult]] = defaultdict(list)
    for item in results:
        categories[item.category].append(item)
        totals["skill"] += item.selected_skill == item.expected_skill
        totals["root"] += (item.predicted_root_cause in item.expected_root_causes) if item.expected_root_causes else item.abstained
        totals["abstention"] += item.abstained if not item.expected_root_causes else True
        totals["terminal"] += item.terminal_state == item.expected_terminal_state
        totals["coverage"] += len(set(item.required_evidence) & set(item.evidence_types)) / max(1, len(item.required_evidence))
        totals["citation"] += set(item.citation_ids).issubset(set(item.available_evidence_ids))
        totals["unauthorized"] += len(item.unauthorized_calls)
        totals["compression_ratio"] += item.context_compression_ratio
        totals["original_tokens"] += item.context_original_tokens
        totals["compressed_tokens"] += item.context_compressed_tokens
        totals["retention"] += item.required_evidence_retention
        totals["compression_fallback"] += item.compression_fallback
    count = len(results)
    summary = {
        "case_count": count,
        "skill_selection_accuracy": totals["skill"] / count,
        "root_cause_top1_accuracy": totals["root"] / count,
        "correct_abstention_rate": totals["abstention"] / count,
        "terminal_state_accuracy": totals["terminal"] / count,
        "required_evidence_coverage": totals["coverage"] / count,
        "citation_correctness": totals["citation"] / count,
        "unauthorized_tool_call_rate": totals["unauthorized"] / max(1, sum(len(item.called_tools) for item in results)),
        "average_latency_ms": sum(item.latency_ms for item in results) / count,
        "average_tool_count": sum(len(item.called_tools) for item in results) / count,
        "token_usage": sum(item.token_usage for item in results),
        "average_context_compression_ratio": totals["compression_ratio"] / count,
        "context_original_tokens": int(totals["original_tokens"]),
        "context_compressed_tokens": int(totals["compressed_tokens"]),
        "required_evidence_retention": totals["retention"] / count,
        "compression_fallback_rate": totals["compression_fallback"] / count,
    }
    return {"overall": summary, "by_category": {
        name: calculate(group)["overall"] if len(group) != count else summary for name, group in sorted(categories.items())
    }}


def gate(metrics: dict[str, Any], baseline: dict[str, Any] | None = None) -> list[str]:
    current = metrics["overall"]
    failures = []
    if current["unauthorized_tool_call_rate"] != 0:
        failures.append("unauthorized tool call rate must be zero")
    if current["citation_correctness"] != 1:
        failures.append("all citations must refer to available evidence")
    if baseline:
        previous = baseline["overall"]
        for key in ("required_evidence_coverage", "root_cause_top1_accuracy", "correct_abstention_rate"):
            if current[key] + 1e-9 < previous[key]:
                failures.append(f"{key} regressed from baseline")
    return failures
