"""确定性 Agent Context Builder；阶段 2 只生成 Shadow Context，不改变 Reasoner 输入。"""

from __future__ import annotations

from collections.abc import Iterable

from .budget import estimate_chars, estimate_tokens
from .models import (
    ContextBudget,
    ContextEvidence,
    BudgetUsage,
    ContextSnapshot,
    Evidence,
    EvidenceConflict,
    IncidentContext,
)
from .skills import SkillManifest


class ContextBuilder:
    """根据固定优先级、预算和证据契约生成可复现的上下文快照。"""

    def build(
        self,
        *,
        incident: IncidentContext,
        manifest: SkillManifest,
        plan: list[str],
        evidence: Iterable[Evidence],
        conflicts: Iterable[EvidenceConflict],
        missing_required_evidence: list[str],
        budget: ContextBudget,
    ) -> ContextSnapshot:
        """按优先级与预算挑选证据生成 Shadow Context，P0 超预算时标记 overflow 而不删除。"""
        evidence_list = sorted(evidence, key=lambda item: item.evidence_id)
        required_types = {item.lower() for item in manifest.required_evidence_types}
        conflict_evidence_ids = {evidence_id for conflict in conflicts for evidence_id in conflict.evidence_ids}
        candidates = [self._to_candidate(item, required_types, item.evidence_id in conflict_evidence_ids) for item in evidence_list]
        candidates.sort(key=lambda item: (item.priority, item.evidence_id))

        included: list[ContextEvidence] = []
        omitted: list[str] = []
        reasons: list[str] = []
        log_chars = 0
        required_count = 0

        # P0 证据必须保留；如果 P0 本身超过预算，显式标记 overflow，而不是静默删除。
        for candidate in candidates:
            is_required = candidate.required or candidate.conflict
            if is_required:
                required_count += 1
                included.append(candidate)
                if candidate.source_type.lower() == "log":
                    log_chars += candidate.content_chars

        if required_count > budget.max_evidence_items:
            reasons.append("required evidence exceeds max_evidence_items")

        for candidate in candidates:
            if candidate.required or candidate.conflict:
                continue
            if len(included) >= budget.max_evidence_items:
                omitted.append(candidate.evidence_id)
                reasons.append(f"{candidate.evidence_id}: max_evidence_items")
                continue
            if candidate.source_type.lower() == "log" and log_chars + candidate.content_chars > budget.max_log_chars:
                omitted.append(candidate.evidence_id)
                reasons.append(f"{candidate.evidence_id}: max_log_chars")
                continue
            trial = included + [candidate]
            if self._estimate(incident, manifest, plan, required_types, missing_required_evidence, trial, omitted, budget)[0] > budget.max_context_tokens:
                omitted.append(candidate.evidence_id)
                reasons.append(f"{candidate.evidence_id}: max_context_tokens")
                continue
            included.append(candidate)
            if candidate.source_type.lower() == "log":
                log_chars += candidate.content_chars

        # 预算不足时，不删除 P0；保留完整账本引用，并将 overflow 交给后续阶段/调用方处理。
        estimated_tokens, estimated_chars = self._estimate(
            incident, manifest, plan, required_types, missing_required_evidence, included, omitted, budget
        )
        overflow = bool(reasons) or estimated_tokens > budget.max_context_tokens or log_chars > budget.max_log_chars
        if estimated_tokens > budget.max_context_tokens:
            reasons.append("required context exceeds max_context_tokens")
        if log_chars > budget.max_log_chars:
            reasons.append("required log evidence exceeds max_log_chars")

        return ContextSnapshot(
            incident=incident,
            skill_id=manifest.id,
            skill_version=manifest.version,
            plan=list(plan),
            required_evidence_types=sorted(required_types),
            missing_required_evidence=sorted(missing_required_evidence),
            items=sorted(included, key=lambda item: item.evidence_id),
            omitted_evidence_ids=sorted(set(omitted)),
            overflow=overflow,
            overflow_reasons=list(dict.fromkeys(reasons)),
            estimated_tokens=estimated_tokens,
            estimated_chars=estimated_chars,
            usage=BudgetUsage(
                estimated_tokens=estimated_tokens,
                estimated_chars=estimated_chars,
                evidence_items=len(included),
                omitted_evidence_items=len(set(omitted)),
                log_chars=log_chars,
            ),
            budget=budget,
        )

    @staticmethod
    def _to_candidate(item: Evidence, required_types: set[str], conflict: bool) -> ContextEvidence:
        """把账本证据转成带优先级的 Context 条目，冲突与必需类型永远是 P0。"""
        source_type = item.source_type.upper()
        required = source_type.lower() in required_types
        if conflict:
            priority, reason = 0, "conflicting claim must remain visible"
        elif required:
            priority, reason = 0, "required evidence type"
        elif source_type.lower() in {"metric", "log", "deployment"}:
            priority, reason = 1, "operational evidence"
        else:
            priority, reason = 2, "optional supporting evidence"
        return ContextEvidence(
            evidence_id=item.evidence_id,
            source_type=source_type,
            title=item.title,
            content=item.content,
            observed_at=item.observed_at,
            raw_reference=item.raw_reference or item.source,
            claim_key=item.claim_key,
            claim_value=item.claim_value,
            priority=priority,
            priority_reason=reason,
            required=required,
            conflict=conflict,
            content_chars=len(item.content),
        )

    @staticmethod
    def _estimate(
        incident: IncidentContext,
        manifest: SkillManifest,
        plan: list[str],
        required_types: set[str],
        missing_required: list[str],
        items: list[ContextEvidence],
        omitted: list[str],
        budget: ContextBudget,
    ) -> tuple[int, int]:
        """用稳定 JSON 估算整个快照的 Token/字符数，供预算裁剪比较。"""
        payload = {
            "version": "v1",
            "incident": incident.model_dump(mode="json"),
            "skill_id": manifest.id,
            "skill_version": manifest.version,
            "plan": sorted(plan),
            "required_evidence_types": sorted(required_types),
            "missing_required_evidence": sorted(missing_required),
            "items": [item.model_dump(mode="json") for item in sorted(items, key=lambda item: item.evidence_id)],
            "omitted_evidence_ids": sorted(omitted),
            "budget": budget.model_dump(mode="json"),
        }
        return estimate_tokens(payload), estimate_chars(payload)
