"""旧调查图与阶段 4 LangGraph 的 Shadow 对比评测。"""

from __future__ import annotations

import argparse
import asyncio
import json
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from app.dynamic_graph import DynamicInvestigationGraph, compare_shadow
from app.graph import InvestigationGraph
from app.langgraph_checkpoint import SQLiteCheckpointSaver
from app.models import StageState, StartRunRequest
from app.reasoner import DeterministicReasoner
from app.tools import ToolRegistry
from evals.runner import FixtureRunbooks, FixtureSource, case_files, dataset_sha256
from evals.schema import EvalCase


ROOT = Path(__file__).resolve().parent


async def compare_case(case: EvalCase, directory: Path) -> dict:
    """对单个 Case 并行跑官方图与动态图，比较根因、引用和工具调用次数。"""
    official_calls: list[str] = []
    official = InvestigationGraph(
        ToolRegistry(FixtureSource(case.tool_fixtures, official_calls), FixtureRunbooks(case.tool_fixtures, official_calls)),
        DeterministicReasoner(),
    )
    request = StartRunRequest(incident=case.incident)
    state = StageState(request=request)
    for stage in ("PLAN", "INVESTIGATE", "AGGREGATE", "DIAGNOSE"):
        state = await official.run_stage(stage, state, callback_url="", callback_token="")

    candidate_calls: list[str] = []
    candidate_legacy = InvestigationGraph(
        ToolRegistry(FixtureSource(case.tool_fixtures, candidate_calls), FixtureRunbooks(case.tool_fixtures, candidate_calls)),
        DeterministicReasoner(),
    )
    saver = SQLiteCheckpointSaver(directory / f"{case.case_id}.sqlite3")
    candidate = await DynamicInvestigationGraph(candidate_legacy, saver).run(request, mode="shadow")
    comparison = compare_shadow(state, candidate)
    await saver.close()
    return {
        "case_id": case.case_id,
        "category": case.category,
        "same_root_cause": comparison.same_root_cause,
        "same_citations": comparison.same_citations,
        "confidence_delta": comparison.confidence_delta,
        "candidate_rounds": comparison.candidate_rounds,
        "candidate_terminal_state": comparison.candidate_terminal_state,
        "official_tool_calls": len(official_calls),
        "candidate_tool_calls": len(candidate_calls),
    }


async def evaluate_shadow(split: str) -> dict:
    """对指定 split 跑 Shadow 评测，汇总根因一致率和候选轮次。"""
    paths = case_files(split)
    cases = [EvalCase.model_validate_json(path.read_text()) for path in paths]
    with tempfile.TemporaryDirectory(prefix="relayops-shadow-") as raw_directory:
        results = [await compare_case(case, Path(raw_directory)) for case in cases]
    count = max(1, len(results))
    return {
        "schema_version": "dynamic-shadow/v1",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "split": split,
        "dataset_sha256": dataset_sha256(paths),
        "case_count": len(results),
        "summary": {
            "root_cause_agreement": sum(item["same_root_cause"] for item in results) / count,
            "citation_agreement": sum(item["same_citations"] for item in results) / count,
            "average_candidate_rounds": sum(item["candidate_rounds"] for item in results) / count,
            "average_confidence_delta": sum(item["confidence_delta"] for item in results) / count,
            "official_tool_calls": sum(item["official_tool_calls"] for item in results),
            "candidate_tool_calls": sum(item["candidate_tool_calls"] for item in results),
        },
        "results": results,
    }


def main() -> int:
    """CLI 入口：写出动态图 Shadow 报告，用于阶段 4 质量对照。"""
    parser = argparse.ArgumentParser()
    parser.add_argument("--split", choices=("validation", "holdout"), default="validation")
    parser.add_argument("--output")
    args = parser.parse_args()
    report = asyncio.run(evaluate_shadow(args.split))
    output = Path(args.output) if args.output else ROOT / "reports" / f"shadow-phase4-{args.split}.json"
    output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"report": str(output), "summary": report["summary"]}, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
