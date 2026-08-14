"""确定性 Context Compressor：压缩低优先级内容，同时保留证据引用。"""

from __future__ import annotations

import hashlib
import re

from .budget import estimate_chars, estimate_tokens
from .models import BudgetUsage, CompressionReport, ContextEvidence, ContextSnapshot, Evidence


COMPRESSION_VERSION = "v1"


class ContextCompressionError(RuntimeError):
    """压缩无法生成可验证结果时抛出，由 Graph 回退到原始 Evidence。"""


class ContextCompressor:
    """不调用 LLM 的可复现压缩器。

    P0/P1（必需、冲突和核心运维证据）保持原文；P2/P3 只做空白归一化、
    重复项去除和有引用的定长摘要。原始 Evidence Ledger 不会被修改。
    """

    def compress(self, snapshot: ContextSnapshot) -> tuple[ContextSnapshot, CompressionReport]:
        """压缩低优先级正文并保留引用；丢失必需证据时抛错，由图回退原文。"""
        original_tokens = snapshot.estimated_tokens
        original_chars = snapshot.estimated_chars
        retained: list[ContextEvidence] = []
        omitted: list[str] = list(snapshot.omitted_evidence_ids)
        seen_optional: set[str] = set()
        strategies = ["structured-field-pruning", "content-hash-dedup", "deterministic-log-summary"]

        for item in sorted(snapshot.items, key=lambda value: (value.priority, value.evidence_id)):
            if item.priority <= 1 or item.required or item.conflict:
                # P0/P1 不允许摘要化，确保关键证据和冲突原文可回查。
                retained.append(item)
                continue
            digest = hashlib.sha256(f"{item.source_type}\0{item.content}".encode()).hexdigest()
            if digest in seen_optional:
                omitted.append(item.evidence_id)
                continue
            seen_optional.add(digest)
            compacted_content = self._compact_text(item.content)
            compacted = item.model_copy(update={
                "content": compacted_content,
                "content_chars": len(compacted_content),
                "priority_reason": item.priority_reason + "; deterministic summary"
                if compacted_content != item.content else item.priority_reason,
            })
            retained.append(compacted)

        retained = sorted(retained, key=lambda item: item.evidence_id)
        omitted = sorted(set(omitted) - {item.evidence_id for item in retained})
        compressed_tokens, compressed_chars = self._estimate(snapshot, retained, omitted)
        required_ids = sorted({item.evidence_id for item in snapshot.items if item.required})
        retained_ids = {item.evidence_id for item in retained}
        retention = 1.0 if not required_ids else len(retained_ids & set(required_ids)) / len(required_ids)
        if retention < 1.0:
            raise ContextCompressionError("required evidence was lost during compression")

        compressed = snapshot.model_copy(update={
            "version": f"{snapshot.version}+compression-{COMPRESSION_VERSION}",
            "items": retained,
            "omitted_evidence_ids": omitted,
            "estimated_tokens": compressed_tokens,
            "estimated_chars": compressed_chars,
            "usage": BudgetUsage(
                estimated_tokens=compressed_tokens,
                estimated_chars=compressed_chars,
                evidence_items=len(retained),
                omitted_evidence_items=len(omitted),
                log_chars=sum(item.content_chars for item in retained if item.source_type.lower() == "log"),
            ),
        })
        report = CompressionReport(
            version=COMPRESSION_VERSION,
            original_tokens=original_tokens,
            compressed_tokens=compressed_tokens,
            original_chars=original_chars,
            compressed_chars=compressed_chars,
            compression_ratio=compressed_tokens / max(1, original_tokens),
            retained_evidence_ids=[item.evidence_id for item in retained],
            omitted_evidence_ids=omitted,
            required_evidence_ids=required_ids,
            required_evidence_retention=retention,
            strategies=strategies,
        )
        return compressed, report

    @staticmethod
    def _compact_text(content: str, limit: int = 320) -> str:
        """归一化空白并截成定长摘要，指向 raw_reference 以便回查原文。"""
        normalized = re.sub(r"\s+", " ", content).strip()
        if len(normalized) <= limit:
            return normalized
        head = max(1, limit - 40)
        return normalized[:head] + " [...deterministic summary; see raw_reference]"

    @staticmethod
    def _estimate(snapshot: ContextSnapshot, items: list[ContextEvidence], omitted: list[str]) -> tuple[int, int]:
        """按与 Builder 相同口径估算压缩后快照大小，用于报告压缩比。"""
        payload = {
            # 版本元数据不计入收益比较，避免“增加压缩版本字段”掩盖正文压缩收益。
            "version": snapshot.version,
            "incident": snapshot.incident.model_dump(mode="json"),
            "skill_id": snapshot.skill_id,
            "skill_version": snapshot.skill_version,
            "plan": sorted(snapshot.plan),
            "required_evidence_types": sorted(snapshot.required_evidence_types),
            "missing_required_evidence": sorted(snapshot.missing_required_evidence),
            "items": [item.model_dump(mode="json") for item in sorted(items, key=lambda item: item.evidence_id)],
            "omitted_evidence_ids": sorted(omitted),
            "budget": snapshot.budget.model_dump(mode="json"),
        }
        return estimate_tokens(payload), estimate_chars(payload)


def context_items_to_evidence(snapshot: ContextSnapshot) -> list[Evidence]:
    """将压缩快照恢复成 Reasoner 兼容的结构化 Evidence 字段。"""
    return [Evidence.model_validate({
            "evidence_id": item.evidence_id,
            "source_type": item.source_type,
            "source": item.raw_reference or "context://compressed",
            "title": item.title,
            "content": item.content,
            "observed_at": item.observed_at,
            "attributes": {"claim_key": item.claim_key, "claim_value": item.claim_value},
            "claim_key": item.claim_key,
            "claim_value": item.claim_value,
            "raw_reference": item.raw_reference,
        })
        for item in snapshot.items
    ]
