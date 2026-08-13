"""阶段 0：生成可复现的 Validation / Holdout Baseline 报告。"""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path

from .runner import ROOT, evaluate, serialize_report


async def record_baseline(output_dir: Path, prefix: str) -> list[Path]:
    output_dir.mkdir(parents=True, exist_ok=True)
    paths: list[Path] = []
    for split in ("validation", "holdout"):
        report = await evaluate(split)
        output = output_dir / f"{prefix}-{split}.json"
        output.write_text(json.dumps(serialize_report(report, split), ensure_ascii=False, indent=2) + "\n")
        paths.append(output)
    return paths


def main() -> int:
    parser = argparse.ArgumentParser(description="Record RelayOps Agent evaluation baseline")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "reports")
    parser.add_argument("--prefix", default="baseline-phase0")
    args = parser.parse_args()
    paths = asyncio.run(record_baseline(args.output_dir, args.prefix))
    for path in paths:
        report = json.loads(path.read_text())
        overall = report["metrics"]["overall"]
        print(json.dumps({
            "split": report["split"],
            "git_commit": report["git_commit"],
            "git_worktree_dirty": report["git_worktree_dirty"],
            "dataset_sha256": report["dataset_sha256"],
            "case_count": overall["case_count"],
            "metrics": overall,
            "report": str(path),
        }, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
