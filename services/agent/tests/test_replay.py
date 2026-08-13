"""阶段 5 Replay、对比和质量门禁测试。"""

from evals.compare import compare_reports
from evals.gates import evaluate_quality_gates


def report(*, latency=100, root=1.0, unauthorized=0.0, retention=1.0, cases=None):
    return {
        "split": "validation", "dataset_sha256": "same",
        "metrics": {"overall": {
            "root_cause_top1_accuracy": root, "correct_abstention_rate": 1.0,
            "required_evidence_coverage": 1.0, "citation_correctness": 1.0,
            "unauthorized_tool_call_rate": unauthorized,
            "required_evidence_retention": retention, "p95_latency_ms": latency,
            "error_rate": 0.0, "timeout_rate": 0.0,
        }},
        "results": cases or [],
    }


def test_compare_reports_returns_case_and_metric_diffs_without_answers():
    baseline = report(cases=[{
        "case_id": "case-1", "selected_skill": "generic_investigation", "called_tools": ["query_logs"],
        "evidence_types": ["log"], "abstained": True, "terminal_state": "PARTIAL", "latency_ms": 100,
        "token_usage": 10,
    }])
    candidate = report(latency=110, cases=[{
        "case_id": "case-1", "selected_skill": "generic_investigation", "called_tools": ["query_metrics", "query_logs"],
        "evidence_types": ["log", "metric"], "abstained": True, "terminal_state": "PARTIAL", "latency_ms": 110,
        "token_usage": 12, "expected_root_causes": ["must-not-be-copied"],
    }])

    result = compare_reports(baseline, candidate)

    assert result["dataset_match"] is True
    assert result["changed_case_count"] == 1
    assert result["metric_delta"]["p95_latency_ms"]["delta"] == 10
    assert "expected_root_causes" not in result["case_diffs"][0]["changed_fields"]


def test_quality_gates_reject_security_quality_and_latency_regressions():
    failures = evaluate_quality_gates(
        report(latency=130, root=0.9, unauthorized=0.1, retention=0.8),
        report(latency=100),
    )
    codes = {item["code"] for item in failures}
    assert {"UNAUTHORIZED_TOOL_CALL", "REQUIRED_EVIDENCE_DROPPED", "ROOT_CAUSE_REGRESSION", "P95_LATENCY_REGRESSION"} <= codes


def test_quality_gates_pass_candidate_with_equal_quality_and_small_latency_change():
    assert evaluate_quality_gates(report(latency=115), report(latency=100)) == []


def test_quality_gates_reject_different_dataset():
    candidate = report(latency=100)
    candidate["dataset_sha256"] = "different"
    failures = evaluate_quality_gates(candidate, report(latency=100))
    assert any(item["code"] == "DATASET_MISMATCH" for item in failures)
