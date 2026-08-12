"""版本化 Skill Catalog、路由规则和证据聚合辅助函数。"""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field, model_validator

from .models import Evidence, EvidenceConflict, IncidentContext, SkillSelection


class MatchConditions(BaseModel):
    fault_types: list[str] = Field(default_factory=list)
    title_keywords: list[str] = Field(default_factory=list)
    labels: dict[str, str] = Field(default_factory=dict)


class SkillManifest(BaseModel):
    id: str
    version: str
    description: str
    match_conditions: MatchConditions
    instructions: list[str]
    allowed_tools: list[str]
    required_evidence_types: list[str]
    optional_evidence_types: list[str] = Field(default_factory=list)
    max_steps: int = Field(ge=1, le=50)
    max_tool_calls: int = Field(ge=1, le=50)
    token_budget: int = Field(ge=100, le=100_000)
    deadline_seconds: int = Field(ge=3, le=300)
    stop_conditions: list[str]
    output_schema: dict[str, Any]
    manifest_sha256: str = ""

    @model_validator(mode="after")
    def unique_tools(self) -> "SkillManifest":
        if len(self.allowed_tools) != len(set(self.allowed_tools)):
            raise ValueError("allowed_tools contains duplicates")
        return self


class SkillCatalog:
    def __init__(self, root: Path | None = None) -> None:
        root = root or Path(__file__).resolve().parent.parent / "skills"
        self.manifests: dict[str, SkillManifest] = {}
        for path in sorted(root.glob("*/v*.json")):
            raw = path.read_bytes()
            manifest = SkillManifest.model_validate_json(raw)
            manifest.manifest_sha256 = hashlib.sha256(raw).hexdigest()
            if manifest.id in self.manifests:
                raise ValueError(f"duplicate skill id: {manifest.id}")
            self.manifests[manifest.id] = manifest
        if "generic_investigation" not in self.manifests:
            raise ValueError("generic_investigation skill is required")

    def get(self, skill_id: str) -> SkillManifest:
        return self.manifests[skill_id]


class DeterministicSkillRouter:
    PRIORITY = ("database_pool_saturation", "dependency_failure", "release_regression")

    def select(self, incident: IncidentContext, catalog: SkillCatalog) -> SkillSelection:
        haystack = f"{incident.title} {incident.fault_type or ''} {' '.join(incident.labels.values())}".lower()
        for skill_id in self.PRIORITY:
            manifest = catalog.manifests[skill_id]
            conditions = manifest.match_conditions
            fault_match = incident.fault_type in conditions.fault_types if incident.fault_type else False
            keyword_match = any(re.search(rf"(?<![a-z0-9]){re.escape(word.lower())}(?![a-z0-9])", haystack)
                                for word in conditions.title_keywords)
            labels_match = bool(conditions.labels) and all(incident.labels.get(key) == value for key, value in conditions.labels.items())
            if fault_match or keyword_match or labels_match:
                return _selection(manifest, "matched deterministic incident conditions", 0.95)
        generic = catalog.get("generic_investigation")
        return _selection(generic, "no specialized skill matched", 0.5)


class ModelSkillRouter:
    def validate_selection(self, skill_id: str, reason: str, confidence: float, catalog: SkillCatalog) -> SkillSelection:
        manifest = catalog.manifests.get(skill_id)
        if manifest is None or confidence < 0.6:
            manifest = catalog.get("generic_investigation")
            return _selection(manifest, "model selection rejected; using generic fallback", 0.5)
        return _selection(manifest, reason, confidence)


def aggregate_evidence(results: list[Any]) -> tuple[list[Evidence], list[EvidenceConflict]]:
    by_hash: dict[str, Evidence] = {}
    claims: dict[str, list[Evidence]] = {}
    for result in results:
        for item in result.evidence + result.counter_evidence:
            digest = item.content_sha256 or hashlib.sha256(item.content.encode()).hexdigest()
            item = item.model_copy(update={"content_sha256": digest})
            by_hash.setdefault(digest, item)
            claim_key = str(item.attributes.get("claim_key", ""))
            if claim_key:
                claims.setdefault(claim_key, []).append(item)
    conflicts: list[EvidenceConflict] = []
    for key, items in claims.items():
        values = sorted({json.dumps(item.attributes.get("claim_value"), sort_keys=True) for item in items})
        if len(values) > 1:
            conflicts.append(EvidenceConflict(conflict_key=key, evidence_ids=[item.evidence_id for item in items],
                values=values, reason="sources report different values for the same claim"))
    return list(by_hash.values()), conflicts


def missing_required(manifest: SkillManifest, evidence: list[Evidence]) -> list[str]:
    present = {item.source_type.lower() for item in evidence}
    return [kind for kind in manifest.required_evidence_types if kind.lower() not in present]


def _selection(manifest: SkillManifest, reason: str, confidence: float) -> SkillSelection:
    return SkillSelection(skill_id=manifest.id, version=manifest.version,
        manifest_sha256=manifest.manifest_sha256, reason=reason, confidence=confidence)
