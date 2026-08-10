from evals.metrics import calculate, gate
from evals.runner import case_files, dataset_sha256, run_case
from evals.schema import CaseResult, EvalCase


def test_dataset_has_30_cases_and_stable_hash() -> None:
    paths = case_files("validation") + case_files("holdout")
    assert len(paths) == 30
    assert dataset_sha256(paths) == dataset_sha256(list(reversed(paths)))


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
