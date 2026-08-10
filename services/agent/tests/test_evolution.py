import pytest
from app.evolution import assert_no_holdout_leak, compare_shadow, shadow_tool, write_candidate


def test_candidate_is_new_file_and_cannot_leak_holdout(tmp_path) -> None:
    path, digest = write_candidate(tmp_path,"SKILL","release","v2",{"instructions":["check metrics"]},{"secret-holdout-001"})
    assert path.exists() and len(digest)==64
    with pytest.raises(FileExistsError): write_candidate(tmp_path,"SKILL","release","v2",{},set())
    with pytest.raises(ValueError): assert_no_holdout_leak({"note":"secret-holdout-001"},{"secret-holdout-001"})


def test_shadow_mocks_write_tools_and_detects_regression() -> None:
    assert shadow_tool("rollback_demo_deployment",{})["status"]=="MOCKED"
    comparison=compare_shadow({"holdout_score":.9},{"holdout_score":.8,"unauthorized_tool_call_rate":0})
    assert comparison["holdout_regressed"] is True
