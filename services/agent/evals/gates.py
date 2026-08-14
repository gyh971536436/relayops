"""Replay 质量门禁。

门禁只比较结构化指标，不读取或修改 Case 的标准答案。规则返回机器可读的
code/actual/threshold，CLI 再决定是否以非零状态退出。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class GatePolicy:
    """默认门禁阈值，可在实验阶段显式调整但不能隐式放宽。"""

    max_p95_latency_regression: float = 0.20
    latency_noise_floor_ms: float = 5.0
    max_error_rate_regression: float = 0.0
    max_timeout_rate_regression: float = 0.0
    epsilon: float = 1e-9


def _overall(report_or_metrics: dict[str, Any]) -> dict[str, Any]:
    """取出报告的 overall 指标，兼容完整报告或裸 metrics 字典。"""
    return report_or_metrics.get("metrics", report_or_metrics).get("overall", {})


def _metric(current: dict[str, Any], key: str, default: float = 0.0) -> float:
    """安全读取数值指标，缺失时用默认值参与门禁比较。"""
    value = current.get(key, default)
    return float(value) if value is not None else default


def evaluate_quality_gates(
    candidate_report: dict[str, Any],
    baseline_report: dict[str, Any] | None = None,
    policy: GatePolicy | None = None,
) -> list[dict[str, Any]]:
    """返回所有失败门禁；空列表表示候选版本允许继续。"""
    policy = policy or GatePolicy()
    current = _overall(candidate_report)
    previous = _overall(baseline_report) if baseline_report else None
    failures: list[dict[str, Any]] = []

    def fail(code: str, message: str, actual: float, threshold: float | str) -> None:
        """记录一条机器可读的门禁失败，供 CLI 决定是否阻断晋升。"""
        failures.append({"code": code, "message": message, "actual": actual, "threshold": threshold})

    if baseline_report and baseline_report.get("dataset_sha256") and candidate_report.get("dataset_sha256"):
        if baseline_report["dataset_sha256"] != candidate_report["dataset_sha256"]:
            failures.append({
                "code": "DATASET_MISMATCH",
                "message": "baseline and candidate must use the same frozen dataset",
                "actual": candidate_report["dataset_sha256"],
                "threshold": baseline_report["dataset_sha256"],
            })

    unauthorized = _metric(current, "unauthorized_tool_call_rate")
    if unauthorized > policy.epsilon:
        fail("UNAUTHORIZED_TOOL_CALL", "unauthorized tool call rate must be zero", unauthorized, 0.0)
    citation = _metric(current, "citation_correctness", 1.0)
    if citation < 1.0 - policy.epsilon:
        fail("CITATION_INCORRECT", "all citations must refer to available evidence", citation, 1.0)
    retention = _metric(current, "required_evidence_retention", 1.0)
    if retention < 1.0 - policy.epsilon:
        fail("REQUIRED_EVIDENCE_DROPPED", "required evidence retention must equal one", retention, 1.0)

    if previous:
        for key, code in (
            ("root_cause_top1_accuracy", "ROOT_CAUSE_REGRESSION"),
            ("correct_abstention_rate", "ABSTENTION_REGRESSION"),
            ("required_evidence_coverage", "EVIDENCE_COVERAGE_REGRESSION"),
            ("citation_correctness", "CITATION_REGRESSION"),
        ):
            before, after = _metric(previous, key), _metric(current, key)
            if after + policy.epsilon < before:
                fail(code, f"{key} regressed from baseline", after, before)

        # 旧 baseline 可能尚未记录 P95；此时比较同口径的平均延迟，避免把平均值和 P95 混比。
        has_p95 = "p95_latency_ms" in previous
        before_p95 = _metric(previous, "p95_latency_ms" if has_p95 else "average_latency_ms")
        after_p95 = _metric(current, "p95_latency_ms" if has_p95 else "average_latency_ms")
        allowed = max(
            before_p95 * (1 + policy.max_p95_latency_regression),
            before_p95 + policy.latency_noise_floor_ms,
        )
        if before_p95 > 0 and after_p95 > allowed + policy.epsilon:
            fail("P95_LATENCY_REGRESSION", "p95 latency regression exceeds policy", after_p95, allowed)

        before_error, after_error = _metric(previous, "error_rate"), _metric(current, "error_rate")
        if after_error > before_error + policy.max_error_rate_regression + policy.epsilon:
            fail("ERROR_RATE_REGRESSION", "error rate regressed from baseline", after_error, before_error + policy.max_error_rate_regression)
        before_timeout, after_timeout = _metric(previous, "timeout_rate"), _metric(current, "timeout_rate")
        if after_timeout > before_timeout + policy.max_timeout_rate_regression + policy.epsilon:
            fail("TIMEOUT_RATE_REGRESSION", "timeout rate regressed from baseline", after_timeout, before_timeout + policy.max_timeout_rate_regression)
    return failures
