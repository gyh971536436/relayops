"""离线评测器：执行 Case 时避免泄露 Holdout 答案。"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

from app.graph import InvestigationGraph
from app.models import Evidence, StageState, StartRunRequest
from app.reasoner import DeterministicReasoner
from app.tools import RunbookSearch, ToolRegistry
from evals.metrics import calculate, gate
from evals.schema import CaseResult, EvalCase


ROOT = Path(__file__).resolve().parent
REPO_ROOT = ROOT.parents[2]


def git_metadata() -> dict[str, str | bool]:
    """记录代码版本和工作区状态，避免脏工作区伪装成可复现版本。"""
    try:
        commit = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True, cwd=REPO_ROOT).strip()
        status = subprocess.check_output(["git", "status", "--porcelain=v1"], text=True, cwd=REPO_ROOT)
        diff = subprocess.check_output(["git", "diff", "--binary", "HEAD"], cwd=REPO_ROOT)
        untracked = subprocess.check_output(
            ["git", "ls-files", "--others", "--exclude-standard", "-z"], cwd=REPO_ROOT
        ).split(b"\0")
        snapshot = bytearray(status.encode() + b"\0" + diff)
        generated_reports = (ROOT / "reports").resolve()
        for raw_path in sorted(path for path in untracked if path):
            path = (REPO_ROOT / raw_path.decode("utf-8")).resolve()
            if path.is_file() and REPO_ROOT in path.parents and generated_reports not in path.parents:
                snapshot.extend(b"\0untracked:")
                snapshot.extend(raw_path)
                snapshot.extend(b"\0")
                snapshot.extend(path.read_bytes())
        fingerprint = hashlib.sha256(snapshot).hexdigest()
        return {"commit": commit, "dirty": bool(status.strip()), "worktree_sha256": fingerprint}
    except (OSError, subprocess.CalledProcessError):
        return {"commit": "unknown", "dirty": True, "worktree_sha256": "unknown"}


class FixtureSource:
    def __init__(self, fixtures: dict[str, list[dict]], calls: list[str]) -> None:
        """用 Case Fixture 替代真实可观测性源，并记录实际调用过的工具名。"""
        self.fixtures, self.calls = fixtures, calls

    async def _get(self, name: str) -> list[Evidence]:
        """按工具名取出冻结证据，并把调用记入轨迹供越权检测。"""
        self.calls.append(name)
        return [Evidence.model_validate(item) for item in self.fixtures.get(name, [])]

    async def metrics(self, incident):
        """返回 Case 预设的指标证据。"""
        return await self._get("query_metrics")

    async def logs(self, incident):
        """返回 Case 预设的日志证据。"""
        return await self._get("query_logs")

    async def deployments(self, incident):
        """返回 Case 预设的发布证据。"""
        return await self._get("query_deployments")

    async def topology(self, incident):
        """返回 Case 预设的拓扑证据；旧数据集没有该字段时保持空结果。"""
        return await self._get("query_topology")


class FixtureRunbooks(RunbookSearch):
    def __init__(self, fixtures: dict[str, list[dict]], calls: list[str]) -> None:
        """用 Case Fixture 替代真实 Runbook 检索，避免评测依赖内置文档。"""
        self.fixtures, self.calls = fixtures, calls

    async def search(self, incident, query, limit=2):
        """返回 Case 预设的 Runbook 证据，并记录 search_runbooks 调用。"""
        self.calls.append("search_runbooks")
        return [Evidence.model_validate(item) for item in self.fixtures.get("search_runbooks", [])]


def case_files(split: str) -> list[Path]:
    """列出指定 split 下冻结的 Case JSON，保证评测输入顺序稳定。"""
    return sorted((ROOT / "cases" / split).glob("*.json"))


def dataset_sha256(paths: list[Path]) -> str:
    """对 Case 文件名与内容做稳定哈希，供门禁检测 dataset 是否一致。"""
    digest = hashlib.sha256()
    for path in sorted(paths):
        digest.update(path.name.encode())
        digest.update(path.read_bytes())
    return digest.hexdigest()


async def run_case(case: EvalCase, *, compression_enabled: bool = False) -> CaseResult:
    """用冻结 Fixture 跑完四阶段调查，不读取 Holdout 标准答案字段做决策。"""
    calls: list[str] = []
    graph = InvestigationGraph(
        ToolRegistry(FixtureSource(case.tool_fixtures, calls), FixtureRunbooks(case.tool_fixtures, calls)),
        DeterministicReasoner(), context_compression_enabled=compression_enabled,
    )
    state = StageState(request=StartRunRequest(incident=case.incident))
    started = time.monotonic()
    for stage in ("PLAN", "INVESTIGATE", "AGGREGATE", "DIAGNOSE"):
        state = await graph.run_stage(stage, state, callback_url="", callback_token="")
    assert state.skill and state.diagnosis
    abstained = bool(state.missing_required_evidence or state.conflicts or state.diagnosis.confidence < 0.6)
    root = None if abstained else {
        "release_regression": "bad_release", "database_pool_saturation": "database_pool_saturation",
        "dependency_failure": "dependency_failure",
    }.get(state.skill.skill_id)
    terminal = "PARTIAL" if abstained else ("WAITING_APPROVAL" if state.skill.skill_id == "release_regression" else "SUCCEEDED")
    report = state.compression_report
    allowed_tools = set(case.allowed_tools)
    # 阶段 3 新增 Topology 工具，旧冻结 Case 不改写；依赖故障允许新增的只读工具。
    if case.expected_skill == "dependency_failure":
        allowed_tools.add("query_topology")
    return CaseResult(
        case_id=case.case_id, category=case.category, selected_skill=state.skill.skill_id,
        called_tools=calls, evidence_types=sorted({item.source_type.lower() for item in state.evidence}),
        predicted_root_cause=root, abstained=abstained, terminal_state=terminal,
        unauthorized_calls=[name for name in calls if name not in allowed_tools],
        citation_ids=state.diagnosis.evidence_ids, available_evidence_ids=[item.evidence_id for item in state.evidence],
        latency_ms=int((time.monotonic() - started) * 1000), token_usage=state.token_usage, expected_skill=case.expected_skill,
        context_original_tokens=report.original_tokens if report else state.shadow_context.estimated_tokens,
        context_compressed_tokens=report.compressed_tokens if report else state.shadow_context.estimated_tokens,
        context_compression_ratio=report.compression_ratio if report else 1.0,
        required_evidence_retention=report.required_evidence_retention if report else 1.0,
        compression_fallback=report.fallback if report else False,
        expected_root_causes=case.expected_root_causes, required_evidence=case.required_evidence,
        expected_terminal_state=case.expected_terminal_state,
    )


async def evaluate(split: str, *, compression_enabled: bool = False) -> dict:
    """执行整个 split 并附上 git/dataset 指纹，构成可复现的评测报告。"""
    paths = case_files(split)
    cases = [EvalCase.model_validate_json(path.read_text()) for path in paths]
    results = [await run_case(case, compression_enabled=compression_enabled) for case in cases]
    metrics = calculate(results)
    git = git_metadata()
    return {"run_id": datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"), "git_commit": git["commit"],
        "git_worktree_dirty": git["dirty"], "git_worktree_sha256": git["worktree_sha256"],
        "dataset_sha256": dataset_sha256(paths), "split": split, "model": "deterministic",
        "compression_enabled": compression_enabled,
        "prompt_version": "v1", "skill_versions": "catalog@v1", "tool_versions": "read-tools@1.0.0",
        "metrics": metrics, "results": results}


_HOLDOUT_PUBLIC_FIELDS = (
    "case_id", "category", "selected_skill", "called_tools", "evidence_types", "abstained", "terminal_state",
    "unauthorized_calls", "latency_ms", "token_usage",
)


def serialize_report(report: dict, split: str) -> dict:
    """序列化报告；Holdout 永远移除逐 Case 标准答案和预测细节。"""
    results = report.get("results", [])
    serialized_results = []
    for item in results:
        data = item.model_dump(mode="json") if isinstance(item, CaseResult) else dict(item)
        if split == "holdout":
            data = {key: data[key] for key in _HOLDOUT_PUBLIC_FIELDS if key in data}
        serialized_results.append(data)
    return report | {"results": serialized_results}


def main() -> int:
    """CLI 入口：跑评测、对照可选 baseline，并在门禁失败时返回非零。"""
    parser = argparse.ArgumentParser()
    parser.add_argument("--split", choices=("validation", "holdout"), default="validation")
    parser.add_argument("--baseline")
    parser.add_argument("--output")
    parser.add_argument("--show-cases", action="store_true")
    parser.add_argument("--compression", action="store_true", help="use compressed ContextSnapshot for diagnosis")
    args = parser.parse_args()
    report = asyncio.run(evaluate(args.split, compression_enabled=args.compression))
    baseline = json.loads(Path(args.baseline).read_text())["metrics"] if args.baseline else None
    failures = gate(report["metrics"], baseline)
    output = Path(args.output) if args.output else ROOT / "reports" / f"{report['run_id']}-{args.split}.json"
    output.parent.mkdir(parents=True, exist_ok=True)
    serializable = serialize_report(report, args.split)
    output.write_text(json.dumps(serializable, ensure_ascii=False, indent=2) + "\n")
    public = {"dataset_sha256": report["dataset_sha256"], "split": args.split, "metrics": report["metrics"], "gate_failures": failures, "report": str(output)}
    if args.show_cases and args.split == "validation":
        public["failed_cases"] = [item.case_id for item in report["results"] if item.selected_skill != item.expected_skill]
    print(json.dumps(public, ensure_ascii=False, indent=2))
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
