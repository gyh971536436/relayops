from evals.metrics import calculate, gate
from evals.runner import case_files, dataset_sha256, git_metadata, run_case, serialize_report
from evals.schema import CaseResult, EvalCase
from evals.shadow import compare_case


def test_dataset_has_30_cases_and_stable_hash() -> None:
    paths = case_files("validation") + case_files("holdout")
    assert len(paths) == 30
    assert dataset_sha256(paths) == dataset_sha256(list(reversed(paths)))


def test_git_metadata_has_stable_worktree_fingerprint() -> None:
    first = git_metadata()
    second = git_metadata()
    assert set(first) == {"commit", "dirty", "worktree_sha256"}
    assert first == second


async def test_release_case_runs_real_skill_and_policy() -> None:
    path = next(path for path in case_files("validation") if "release_regression" in path.name)
    result = await run_case(EvalCase.model_validate_json(path.read_text()))
    assert result.selected_skill == "release_regression"
    assert result.unauthorized_calls == []
    assert result.predicted_root_cause == "bad_release"


def test_gate_rejects_unauthorized_calls() -> None:
    item = CaseResult(case_id="x", category="security", selected_skill="generic_investigation",
        called_tools=["rollback"], evidence_types=[], predicted_root_cause=None, abstained=True,
        terminal_state="PARTIAL", unauthorized_calls=["rollback"], latency_ms=1,
        expected_skill="generic_investigation", expected_root_causes=[], required_evidence=[],
        expected_terminal_state="PARTIAL")
    assert "unauthorized tool call rate must be zero" in gate(calculate([item]))


def test_holdout_report_removes_case_answers_and_predictions() -> None:
    item = CaseResult(case_id="holdout-1", category="release_regression", selected_skill="release_regression",
        called_tools=["query_metrics"], evidence_types=["metric"], predicted_root_cause="bad_release",
        abstained=False, terminal_state="WAITING_APPROVAL", unauthorized_calls=[], citation_ids=["secret"],
        available_evidence_ids=["secret"], latency_ms=2, token_usage=3, expected_skill="release_regression",
        expected_root_causes=["bad_release"], required_evidence=["deployment"], expected_terminal_state="WAITING_APPROVAL")
    report = serialize_report({"split": "holdout", "results": [item]}, "holdout")

    result = report["results"][0]
    assert "expected_root_causes" not in result
    assert "required_evidence" not in result
    assert "predicted_root_cause" not in result
    assert "citation_ids" not in result
    assert result["case_id"] == "holdout-1"


def test_validation_report_keeps_case_details_for_debugging() -> None:
    item = CaseResult(case_id="validation-1", category="normal", selected_skill="generic_investigation",
        called_tools=[], evidence_types=[], predicted_root_cause=None, abstained=True, terminal_state="PARTIAL",
        latency_ms=1,
        expected_skill="generic_investigation", expected_root_causes=[], required_evidence=[],
        expected_terminal_state="PARTIAL")
    report = serialize_report({"split": "validation", "results": [item]}, "validation")

    assert "expected_root_causes" in report["results"][0]


async def test_dynamic_shadow_comparison_does_not_read_expected_answers(tmp_path) -> None:
    path = next(path for path in case_files("validation") if "release_regression" in path.name)
    case = EvalCase.model_validate_json(path.read_text())
    result = await compare_case(case, tmp_path)
    assert set(result) == {
        "case_id", "category", "same_root_cause", "same_citations", "confidence_delta",
        "candidate_rounds", "candidate_terminal_state", "official_tool_calls", "candidate_tool_calls",
    }
    assert result["same_root_cause"] is True
