"""Runbook Hybrid Retrieval 的 Precision/Recall/MRR/Citation 离线评测。"""

from __future__ import annotations

import argparse
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

from app.knowledge import InMemoryKnowledgeRepository, KnowledgeDocument, KnowledgeSearchRequest, RetrievalWeights


ROOT = Path(__file__).resolve().parent
DATASET = ROOT / "retrieval_dataset.json"


async def evaluate(split: str, *, weights: RetrievalWeights | None = None, k: int = 3) -> dict:
    """在固定知识文档上运行指定 split，返回可复现检索指标。"""
    raw = json.loads(DATASET.read_text())
    repository = InMemoryKnowledgeRepository([KnowledgeDocument.model_validate(item) for item in raw["documents"]])
    cases = [item for item in raw["cases"] if item["split"] == split]
    weight_config = weights or RetrievalWeights()
    results = []
    for case in cases:
        hits = await repository.search(KnowledgeSearchRequest(
            tenant_id=case["tenant_id"], service_name=case["service_name"], environment=case["environment"],
            incident_type=case["incident_type"], query=case["query"], limit=k, weights=weight_config,
        ))
        expected = set(case["expected_documents"])
        retrieved = [item.document_id for item in hits]
        relevant = [index for index, item in enumerate(retrieved, start=1) if item in expected]
        results.append({
            "case_id": case["case_id"],
            "retrieved_documents": retrieved,
            "expected_documents": sorted(expected),
            "precision_at_k": sum(item in expected for item in retrieved) / max(1, k),
            "recall_at_k": sum(item in expected for item in retrieved) / max(1, len(expected)),
            "reciprocal_rank": 1 / relevant[0] if relevant else 0.0,
            "citation_accuracy": sum(bool(item.chunk_id and item.content_hash and item.version) for item in hits) / max(1, len(hits)),
        })
    count = max(1, len(results))
    return {
        "schema_version": "retrieval-eval/v1",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "split": split,
        "dataset_sha256": hashlib.sha256(DATASET.read_bytes()).hexdigest(),
        "case_count": len(results),
        "k": k,
        "weights": weight_config.model_dump(),
        "metrics": {
            "precision_at_k": sum(item["precision_at_k"] for item in results) / count,
            "recall_at_k": sum(item["recall_at_k"] for item in results) / count,
            "mrr": sum(item["reciprocal_rank"] for item in results) / count,
            "citation_accuracy": sum(item["citation_accuracy"] for item in results) / count,
        },
        "results": results,
    }


async def main_async(args: argparse.Namespace) -> int:
    """CLI 入口；Validation 可调权重，Holdout 使用最终配置验收。"""
    report = await evaluate(args.split, weights=RetrievalWeights(
        lexical=args.lexical_weight, vector=args.vector_weight,
        metadata=args.metadata_weight, verified=args.verified_weight, recency=args.recency_weight,
    ), k=args.k)
    output = Path(args.output) if args.output else ROOT / "reports" / f"retrieval-phase5-{args.split}.json"
    output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"report": str(output), "metrics": report["metrics"]}, ensure_ascii=False, indent=2))
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--split", choices=("validation", "holdout"), default="validation")
    parser.add_argument("--output")
    parser.add_argument("--k", type=int, default=3)
    parser.add_argument("--lexical-weight", type=float, default=0.55)
    parser.add_argument("--vector-weight", type=float, default=0.35)
    parser.add_argument("--metadata-weight", type=float, default=0.10)
    parser.add_argument("--verified-weight", type=float, default=0.05)
    parser.add_argument("--recency-weight", type=float, default=0.05)
    return __import__("asyncio").run(main_async(parser.parse_args()))


if __name__ == "__main__":
    raise SystemExit(main())
