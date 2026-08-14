"""版本化 Agent Skill 和反馈机制使用的策略/演进辅助函数。"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any


WRITE_TOOLS = {"rollback_demo_deployment", "run_shell", "deploy", "delete"}


def assert_no_holdout_leak(candidate: dict[str, Any], holdout_case_ids: set[str]) -> None:
    """禁止候选产物包含 Holdout Case ID，防止评测答案泄漏进 Skill 演进。"""
    encoded = json.dumps(candidate, ensure_ascii=False, sort_keys=True)
    leaked = sorted(case_id for case_id in holdout_case_ids if case_id in encoded)
    if leaked:
        raise ValueError("candidate contains holdout identifiers")


def write_candidate(root: Path, artifact_type: str, artifact_id: str, version: str, diff: dict[str, Any], holdout_ids: set[str]) -> tuple[Path, str]:
    """把版本化候选 Skill/策略写成新文件，禁止覆盖已有版本。"""
    assert_no_holdout_leak(diff, holdout_ids)
    body = json.dumps({"artifact_type": artifact_type, "artifact_id": artifact_id, "version": version, "diff": diff}, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    target = root / artifact_type.lower() / artifact_id / f"{version}.candidate.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("x") as stream:
        stream.write(body)
    return target, hashlib.sha256(body.encode()).hexdigest()


def shadow_tool(name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    """Shadow 评测中拦截写工具，只记录调用哈希而不真正改系统。"""
    if name in WRITE_TOOLS:
        return {"status": "MOCKED", "tool_name": name, "arguments_sha256": hashlib.sha256(json.dumps(arguments, sort_keys=True).encode()).hexdigest()}
    return {"status": "READ_ONLY", "tool_name": name}


def compare_shadow(active: dict[str, Any], candidate: dict[str, Any]) -> dict[str, Any]:
    """比较现行与候选策略的 Skill、工具轨迹和 Holdout 分数，检测回归。"""
    return {"skill_changed": active.get("skill") != candidate.get("skill"),
        "tool_trace_changed": active.get("tools") != candidate.get("tools"),
        "unauthorized_tool_call_rate": candidate.get("unauthorized_tool_call_rate", 1),
        "holdout_regressed": candidate.get("holdout_score", 0) < active.get("holdout_score", 0)}
