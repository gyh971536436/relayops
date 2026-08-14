"""Evidence Ledger：证据的标准化、去重、冲突检测和引用校验。"""

from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from typing import Any, Iterable

from .models import Evidence, EvidenceConflict, InvestigationResult


LEDGER_VERSION = "v1"


class EvidenceLedger:
    """一次 Agent Run 内的确定性证据账本。

    Ledger 不改写证据内容，只补齐可计算的元数据。重复证据按内容哈希合并，
    同一 claim 的不同值全部保留并生成 Conflict，避免模型上下文丢失反证。
    """

    version = LEDGER_VERSION

    def __init__(self, items: Iterable[Evidence] | None = None) -> None:
        """用已有证据初始化账本，并立即重建冲突，供聚合阶段使用。"""
        self._by_hash: dict[str, Evidence] = {}
        self._hash_by_id: dict[str, str] = {}
        self._claims: dict[str, list[str]] = defaultdict(list)
        self._conflicts: list[EvidenceConflict] = []
        if items:
            for item in items:
                self.add(item)
        self._rebuild_conflicts()

    def add(self, item: Evidence) -> Evidence:
        """标准化并加入证据；返回账本中实际保留的对象。"""
        normalized = self._normalize(item)
        digest = normalized.content_sha256
        assert digest is not None
        previous_digest = self._hash_by_id.get(normalized.evidence_id)
        if previous_digest is not None and previous_digest != digest:
            raise ValueError(f"evidence_id maps to multiple content hashes: {normalized.evidence_id}")
        existing = self._by_hash.get(digest)
        if existing is not None:
            # 相同内容来自多个工具时，保留第一条稳定内容，但合并可追溯关系。
            self._hash_by_id.setdefault(normalized.evidence_id, digest)
            merged = existing.model_copy(update={
                "claim_key": existing.claim_key or normalized.claim_key,
                "claim_value": existing.claim_value if existing.claim_value is not None else normalized.claim_value,
                "raw_reference": existing.raw_reference or normalized.raw_reference,
                "supports": sorted(set(existing.supports) | set(normalized.supports)),
                "contradicts": sorted(set(existing.contradicts) | set(normalized.contradicts)),
                "supports_hypotheses": sorted(set(existing.supports_hypotheses) | set(normalized.supports_hypotheses)),
                "contradicts_hypotheses": sorted(set(existing.contradicts_hypotheses) | set(normalized.contradicts_hypotheses)),
            })
            self._by_hash[digest] = merged
            if merged.claim_key and merged.evidence_id not in self._claims[merged.claim_key]:
                self._claims[merged.claim_key].append(merged.evidence_id)
            self._rebuild_conflicts()
            return merged
        self._by_hash[digest] = normalized
        self._hash_by_id[normalized.evidence_id] = digest
        if normalized.claim_key:
            if normalized.evidence_id not in self._claims[normalized.claim_key]:
                self._claims[normalized.claim_key].append(normalized.evidence_id)
        self._rebuild_conflicts()
        return normalized

    def add_result(self, result: InvestigationResult) -> None:
        """加入 Specialist 的支持证据和反证。"""
        for item in (*result.evidence, *result.counter_evidence):
            self.add(item)
        self._rebuild_conflicts()

    def snapshot(self) -> list[Evidence]:
        """返回按 evidence_id 稳定排序的不可变快照。"""
        return sorted(self._by_hash.values(), key=lambda item: item.evidence_id)

    @property
    def conflicts(self) -> list[EvidenceConflict]:
        """返回当前账本中的证据冲突副本，供诊断降权和 Context 保留双方事实。"""
        return list(self._conflicts)

    def find_by_claim(self, claim_key: str) -> list[Evidence]:
        """按 claim_key 找出同一主张的全部证据，冲突检测不会丢弃任一侧。"""
        ids = set(self._claims.get(claim_key, []))
        return sorted((item for item in self._by_hash.values() if item.evidence_id in ids), key=lambda item: item.evidence_id)

    def validate_citations(self, evidence_ids: Iterable[str]) -> list[str]:
        """返回无法在账本中找到的引用，不静默修正模型输出。"""
        available = {item.evidence_id for item in self._by_hash.values()}
        return sorted(set(evidence_ids) - available)

    def conflict_ids(self) -> list[str]:
        """返回稳定的冲突 ID 列表，写入诊断以便调用方回查矛盾证据。"""
        return [self.conflict_id(item) for item in self._conflicts]

    @staticmethod
    def conflict_id(conflict: EvidenceConflict) -> str:
        """用冲突键、证据 ID 和取值生成稳定哈希 ID，供跨阶段引用。"""
        payload = json.dumps({
            "key": conflict.conflict_key,
            "evidence_ids": sorted(conflict.evidence_ids),
            "values": sorted(conflict.values),
        }, ensure_ascii=False, sort_keys=True)
        return "conflict:" + hashlib.sha256(payload.encode()).hexdigest()[:16]

    @staticmethod
    def _normalize(item: Evidence) -> Evidence:
        """补齐 claim/raw_reference/content_sha256，兼容旧工具把字段放在 attributes 里。"""
        attributes = dict(item.attributes)
        claim_key = item.claim_key or _optional_string(attributes.get("claim_key"))
        claim_value = item.claim_value if item.claim_value is not None else attributes.get("claim_value")
        raw_reference = item.raw_reference or _optional_string(attributes.get("raw_reference")) or item.source
        digest = item.content_sha256 or hashlib.sha256(item.content.encode("utf-8")).hexdigest()
        return item.model_copy(update={
            "claim_key": claim_key,
            "claim_value": claim_value,
            "raw_reference": raw_reference,
            "content_sha256": digest,
        })

    def _rebuild_conflicts(self) -> None:
        """同一 claim 出现不同值时生成冲突，保证反证进入后续 Context。"""
        conflicts: list[EvidenceConflict] = []
        for claim_key in sorted(self._claims):
            items = self.find_by_claim(claim_key)
            values = sorted({json.dumps(item.claim_value, ensure_ascii=False, sort_keys=True, default=str) for item in items})
            if len(values) <= 1:
                continue
            conflicts.append(EvidenceConflict(
                conflict_key=claim_key,
                evidence_ids=[item.evidence_id for item in items],
                values=values,
                reason="sources report different values for the same claim",
                source_types=sorted({item.source_type for item in items}),
            ))
        self._conflicts = conflicts


def ledger_from_results(results: list[InvestigationResult]) -> EvidenceLedger:
    """从全部 Specialist 结果构建账本，是聚合阶段的入口。"""
    ledger = EvidenceLedger()
    for result in results:
        ledger.add_result(result)
    return ledger


def _optional_string(value: Any) -> str | None:
    """把空字符串当作缺失，避免把空白 claim 当成有效字段。"""
    if value is None:
        return None
    value = str(value).strip()
    return value or None
