from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid4

from pydantic import BaseModel, Field


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class RunStatus(StrEnum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    PARTIAL = "PARTIAL"
    FAILED = "FAILED"
    TIMED_OUT = "TIMED_OUT"
    CANCELLED = "CANCELLED"


class IncidentContext(BaseModel):
    incident_id: UUID
    room_id: UUID
    title: str = Field(min_length=3, max_length=200)
    severity: str
    service_name: str
    environment: str
    current_version: str | None = None
    labels: dict[str, str] = Field(default_factory=dict)
    fault_type: str | None = None


class RunLimits(BaseModel):
    deadline_seconds: int = Field(default=30, ge=3, le=300)
    max_tool_calls: int = Field(default=12, ge=4, le=50)
    token_budget: int = Field(default=12_000, ge=1_000, le=100_000)


class StartRunRequest(BaseModel):
    run_id: UUID = Field(default_factory=uuid4)
    incident: IncidentContext
    limits: RunLimits = Field(default_factory=RunLimits)
    callback_url: str | None = None
    callback_token: str | None = None
    callback_required: bool = False
    task_id: UUID | None = None
    trace_id: str | None = Field(default=None, pattern=r"^[0-9a-f]{32}$")


class Evidence(BaseModel):
    evidence_id: str
    source_type: str
    source: str
    title: str
    content: str
    observed_at: datetime = Field(default_factory=utcnow)
    attributes: dict[str, Any] = Field(default_factory=dict)
    supports_hypotheses: list[str] = Field(default_factory=list)
    contradicts_hypotheses: list[str] = Field(default_factory=list)
    freshness: str = "current"
    source_reliability: str = "fixture"
    content_sha256: str | None = None
    # 下面字段是 Evidence Ledger 的显式契约；旧工具仍可把它们放在 attributes 中。
    claim_key: str | None = None
    claim_value: Any = None
    raw_reference: str | None = None
    supports: list[str] = Field(default_factory=list)
    contradicts: list[str] = Field(default_factory=list)


class EvidenceConflict(BaseModel):
    conflict_key: str
    evidence_ids: list[str]
    values: list[str]
    reason: str
    source_types: list[str] = Field(default_factory=list)


class SkillSelection(BaseModel):
    skill_id: str
    version: str
    manifest_sha256: str
    reason: str
    confidence: float = Field(ge=0, le=1)


class InvestigationResult(BaseModel):
    agent: str
    status: RunStatus = RunStatus.SUCCEEDED
    summary: str
    confidence: float = Field(ge=0, le=1)
    evidence: list[Evidence] = Field(default_factory=list)
    counter_evidence: list[Evidence] = Field(default_factory=list)
    remaining_questions: list[str] = Field(default_factory=list)


class SpecialistAnalysis(BaseModel):
    summary: str
    confidence: float = Field(ge=0, le=1)
    remaining_questions: list[str] = Field(default_factory=list)


class Diagnosis(BaseModel):
    summary: str
    root_cause_hypothesis: str
    confidence: float = Field(ge=0, le=1)
    evidence_ids: list[str]
    conflict_ids: list[str] = Field(default_factory=list)
    recommended_action: str
    limitations: list[str] = Field(default_factory=list)
    proposed_tool: str | None = None


class RunView(BaseModel):
    run_id: UUID
    status: RunStatus
    current_step: str
    incident: IncidentContext
    started_at: datetime
    finished_at: datetime | None = None
    results: list[InvestigationResult] = Field(default_factory=list)
    diagnosis: Diagnosis | None = None
    error: str | None = None


class StepEvent(BaseModel):
    step_key: str
    agent_name: str
    step_type: str
    status: RunStatus
    summary: str
    output: dict[str, Any] = Field(default_factory=dict)
    occurred_at: datetime = Field(default_factory=utcnow)


class StartVerificationRequest(BaseModel):
    run_id: UUID
    incident: IncidentContext
    tool_call_id: UUID
    callback_url: str
    callback_token: str
    callback_required: bool = False
    trace_id: str | None = Field(default=None, pattern=r"^[0-9a-f]{32}$")


class VerificationResult(BaseModel):
    recovered: bool
    observed_version: str
    error_rate: float = Field(ge=0, le=1)
    request_count: int = Field(ge=0)
    summary: str


class StageState(BaseModel):
    request: StartRunRequest
    plan: list[str] = Field(default_factory=list)
    results: list[InvestigationResult] = Field(default_factory=list)
    evidence: list[Evidence] = Field(default_factory=list)
    diagnosis: Diagnosis | None = None
    skill: SkillSelection | None = None
    conflicts: list[EvidenceConflict] = Field(default_factory=list)
    missing_required_evidence: list[str] = Field(default_factory=list)
    evidence_ledger_version: str = "v1"
    evidence_ids: list[str] = Field(default_factory=list)
    tool_calls_used: int = 0
    token_usage: int = 0


class DurableTaskStatus(StrEnum):
    PENDING = "PENDING"
    LEASED = "LEASED"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    DEAD = "DEAD"


class AgentTask(BaseModel):
    task_id: UUID
    run_id: UUID
    task_type: str
    status: DurableTaskStatus
    input: dict[str, Any]
    current_stage: str
    attempt: int
    max_attempts: int
    available_at: datetime
    lease_owner: str | None = None
    lease_until: datetime | None = None
    heartbeat_at: datetime | None = None
    last_error: str | None = None
    deadline_at: datetime
    created_at: datetime
    updated_at: datetime
    finished_at: datetime | None = None


class AgentCheckpoint(BaseModel):
    checkpoint_id: UUID
    run_id: UUID
    task_id: UUID
    sequence: int
    stage: str
    graph_version: str
    skill_id: str | None = None
    skill_version: str | None = None
    manifest_sha256: str | None = None
    state: dict[str, Any]
    state_sha256: str
    created_at: datetime


class AgentTaskLease(BaseModel):
    task: AgentTask
    checkpoint: AgentCheckpoint | None = None
