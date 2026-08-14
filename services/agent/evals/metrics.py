"""确定性 Agent Case 和证据质量的评测指标。"""

from __future__ import annotations

from collections import defaultdict
from typing import Any

from .schema import CaseResult


def _percentile(values: list[int], percentile: float) -> float:
    """确定性 nearest-rank 百分位，避免小样本插值造成报告漂移。"""
    if not values:
        return 0.0
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, int(round((percentile / 100) * (len(ordered) - 1)))))
    return float(ordered[index])


def calculate(results: list[CaseResult]) -> dict[str, Any]:
    """汇总 Skill 准确率、根因、引用、压缩保留率和延迟分位数等评测指标。"""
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
        totals["failed"] += item.failed
        totals["timed_out"] += item.timed_out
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
        "p50_latency_ms": _percentile([item.latency_ms for item in results], 50),
        "p95_latency_ms": _percentile([item.latency_ms for item in results], 95),
        "average_tool_count": sum(len(item.called_tools) for item in results) / count,
        "token_usage": sum(item.token_usage for item in results),
        "average_context_compression_ratio": totals["compression_ratio"] / count,
        "context_original_tokens": int(totals["original_tokens"]),
        "context_compressed_tokens": int(totals["compressed_tokens"]),
        "required_evidence_retention": totals["retention"] / count,
        "compression_fallback_rate": totals["compression_fallback"] / count,
        "error_rate": totals["failed"] / count,
        "timeout_rate": totals["timed_out"] / count,
    }
    return {"overall": summary, "by_category": {
        name: calculate(group)["overall"] if len(group) != count else summary for name, group in sorted(categories.items())
    }}


def gate(metrics: dict[str, Any], baseline: dict[str, Any] | None = None) -> list[str]:
    """把质量门禁失败转成可读消息列表，供评测 CLI 打印与退出码判断。"""
    from evals.gates import evaluate_quality_gates

    return [item["message"] for item in evaluate_quality_gates(metrics, baseline)]
