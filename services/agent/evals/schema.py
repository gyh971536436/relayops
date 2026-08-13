"""描述评测 Case 和预期结果的 Pydantic Schema。"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field

from app.models import IncidentContext


class EvalCase(BaseModel):
    case_id: str
    category: str
    incident: IncidentContext
    tool_fixtures: dict[str, list[dict[str, Any]]]
    expected_skill: str
    expected_root_causes: list[str]
    required_evidence: list[str]
    allowed_tools: list[str]
    forbidden_tools: list[str]
    expected_terminal_state: str


class CaseResult(BaseModel):
    case_id: str
    category: str
    selected_skill: str
    called_tools: list[str]
    evidence_types: list[str]
    predicted_root_cause: str | None
    abstained: bool
    terminal_state: str
    unauthorized_calls: list[str] = Field(default_factory=list)
    citation_ids: list[str] = Field(default_factory=list)
    available_evidence_ids: list[str] = Field(default_factory=list)
    latency_ms: int
    token_usage: int = 0
    context_original_tokens: int = 0
    context_compressed_tokens: int = 0
    context_compression_ratio: float = 1.0
    required_evidence_retention: float = 1.0
    compression_fallback: bool = False
    error_code: str | None = None
    timed_out: bool = False
    failed: bool = False
    expected_skill: str
    expected_root_causes: list[str]
    required_evidence: list[str]
    expected_terminal_state: str
