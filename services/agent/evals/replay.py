"""Incident Replay 入口：使用冻结 Fixture 重放 baseline/candidate。"""

from __future__ import annotations

import argparse
import asyncio
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from evals.compare import compare_reports
from evals.gates import GatePolicy, evaluate_quality_gates
from evals.runner import ROOT, evaluate, serialize_report


@dataclass(frozen=True)
class ReplayConfig:
    variant: str
    compression_enabled: bool = False
    prompt_version: str = "v1"
    skill_versions: str = "catalog@v1"
    tool_versions: str = "read-tools@1.0.0"
    model: str = "deterministic"


async def replay(split: str, config: ReplayConfig) -> dict[str, Any]:
    """执行离线 Replay，并补充版本元数据。"""
    report = await evaluate(split, compression_enabled=config.compression_enabled)
    report.update({
        "variant": config.variant,
        "prompt_version": config.prompt_version,
        "skill_versions": config.skill_versions,
        "tool_versions": config.tool_versions,
        "model": config.model,
    })
    return report


def read_report(path: Path) -> dict[str, Any]:
    """读取并校验 Replay 报告必须包含 metrics 与 results。"""
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict) or "metrics" not in value or "results" not in value:
        raise ValueError(f"invalid replay report: {path}")
    return value


async def replay_pair(
    split: str,
    baseline_path: Path | None,
    candidate_config: ReplayConfig,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """读取固定 baseline，并重放当前 candidate。"""
    if baseline_path is None:
        baseline_path = ROOT / "reports" / f"baseline-phase0-{split}.json"
    baseline = read_report(baseline_path)
    candidate = await replay(split, candidate_config)
    return baseline, candidate


def _write_report(path: Path, report: dict[str, Any], split: str) -> None:
    """按 split 序列化报告；Holdout 会去掉逐 Case 标准答案。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(serialize_report(report, split), ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def main() -> int:
    """CLI 入口：重放 candidate 并对照 baseline，可选在门禁失败时非零退出。"""
    parser = argparse.ArgumentParser(description="Replay RelayOps incidents and compare candidate against baseline")
    parser.add_argument("--split", choices=("validation", "holdout"), default="validation")
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--candidate", type=Path, help="optional candidate report path; otherwise replay current code")
    parser.add_argument("--output", type=Path, help="candidate report output path")
    parser.add_argument("--compression", action="store_true", help="candidate uses compressed ContextSnapshot")
    parser.add_argument("--json", action="store_true", help="print machine-readable comparison JSON")
    parser.add_argument("--fail-on-regression", action="store_true", help="exit 1 when a quality gate fails")
    args = parser.parse_args()

    baseline_path = args.baseline or ROOT / "reports" / f"baseline-phase0-{args.split}.json"
    baseline = read_report(baseline_path)
    if args.candidate:
        candidate = read_report(args.candidate)
    else:
        candidate = asyncio.run(replay(args.split, ReplayConfig(variant="candidate", compression_enabled=args.compression)))
        if args.output:
            _write_report(args.output, candidate, args.split)

    comparison = compare_reports(
        baseline, candidate, split=args.split, include_case_diffs=args.split == "validation",
    )
    failures = evaluate_quality_gates(candidate, baseline, GatePolicy())
    result = {
        "split": args.split,
        "baseline": {"path": str(baseline_path), "git_commit": baseline.get("git_commit"), "variant": baseline.get("variant", "baseline")},
        "candidate": {"path": str(args.candidate) if args.candidate else None, "git_commit": candidate.get("git_commit"), "variant": candidate.get("variant", "candidate")},
        "dataset_sha256": candidate.get("dataset_sha256"),
        "comparison": comparison,
        "gate_failures": failures,
    }
    if args.json:
        print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        overall = comparison["metric_delta"]
        print(f"Replay {args.split}: {comparison['changed_case_count']} changed cases")
        print(json.dumps({"metric_delta": overall, "gate_failures": failures}, ensure_ascii=False, indent=2))
    return 1 if args.fail_on_regression and failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
