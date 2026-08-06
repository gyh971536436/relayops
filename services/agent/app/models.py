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


class IncidentContext(BaseModel):
    incident_id: UUID
    room_id: UUID
    title: str = Field(min_length=3, max_length=200)
    severity: str
    service_name: str
    environment: str
    current_version: str | None = None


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


class Evidence(BaseModel):
    evidence_id: str
    source_type: str
    source: str
    title: str
    content: str
    observed_at: datetime = Field(default_factory=utcnow)
    attributes: dict[str, Any] = Field(default_factory=dict)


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
    recommended_action: str
    limitations: list[str] = Field(default_factory=list)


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


class VerificationResult(BaseModel):
    recovered: bool
    observed_version: str
    error_rate: float = Field(ge=0, le=1)
    request_count: int = Field(ge=0)
    summary: str
