from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from enum import StrEnum
from typing import Any, Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, Field


def utcnow() -> datetime:
    """返回带 UTC 时区的当前时间，供 Run、证据和步骤事件使用统一时钟。"""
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
    tenant_id: str = Field(default="default", min_length=1, max_length=128)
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
    max_context_tokens: int = Field(default=8_000, ge=256, le=100_000)
    reserved_output_tokens: int = Field(default=1_000, ge=0, le=50_000)
    max_evidence_items: int = Field(default=64, ge=1, le=1_000)
    max_log_chars: int = Field(default=12_000, ge=256, le=1_000_000)


class StartRunRequest(BaseModel):
    run_id: UUID = Field(default_factory=uuid4)
    incident: IncidentContext
    limits: RunLimits = Field(default_factory=RunLimits)
    callback_url: str | None = None
    callback_token: str | None = None
    callback_required: bool = False
    task_id: UUID | None = None
    fencing_token: int = Field(default=0, ge=0)
    trace_id: str | None = Field(default=None, pattern=r"^[0-9a-f]{32}$")
    degradation_level: str = Field(default="NORMAL", pattern=r"^(NORMAL|DEGRADED|CRITICAL)$")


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


class TopologyEdge(BaseModel):
    """拓扑专家返回的只读调用边，最终会转换为可引用 Evidence。"""

    source_service: str = Field(min_length=1, max_length=128)
    target_service: str = Field(min_length=1, max_length=128)
    relation: str = Field(default="calls", min_length=1, max_length=64)
    symptom: str = Field(default="", max_length=512)
    latency_ms: float | None = Field(default=None, ge=0)
    error_rate: float | None = Field(default=None, ge=0, le=1)
    observed_at: datetime = Field(default_factory=utcnow)


class EvidenceConflict(BaseModel):
    conflict_key: str
    evidence_ids: list[str]
    values: list[str]
    reason: str
    source_types: list[str] = Field(default_factory=list)


class ContextBudget(BaseModel):
    """一次 Context Build 的显式预算；估算只用于治理，不声称等于模型真实 Token。"""

    max_context_tokens: int = Field(ge=256, le=100_000)
    reserved_output_tokens: int = Field(ge=0, le=50_000)
    max_evidence_items: int = Field(ge=1, le=1_000)
    max_tool_calls: int = Field(ge=1, le=50)
    max_log_chars: int = Field(ge=256, le=1_000_000)
    estimator_version: str = "chars-per-four-v1"


class ContextEvidence(BaseModel):
    """Context 中的一条结构化证据，保留回查原文所需的引用。"""

    evidence_id: str
    source_type: str
    title: str
    content: str
    observed_at: datetime
    raw_reference: str | None = None
    claim_key: str | None = None
    claim_value: Any = None
    priority: int = Field(ge=0, le=3)
    priority_reason: str
    required: bool = False
    conflict: bool = False
    content_chars: int = Field(ge=0)


class BudgetUsage(BaseModel):
    """本次快照的预算消耗，便于 Shadow 对比和后续评测。"""

    estimated_tokens: int = Field(ge=0)
    estimated_chars: int = Field(ge=0)
    evidence_items: int = Field(ge=0)
    omitted_evidence_items: int = Field(ge=0)
    log_chars: int = Field(ge=0)


class CompressionReport(BaseModel):
    """一次压缩的可解释结果；原始证据仍由 Evidence Ledger 保存。"""

    version: str = "v1"
    original_tokens: int = Field(ge=0)
    compressed_tokens: int = Field(ge=0)
    original_chars: int = Field(ge=0)
    compressed_chars: int = Field(ge=0)
    compression_ratio: float = Field(ge=0)
    retained_evidence_ids: list[str] = Field(default_factory=list)
    omitted_evidence_ids: list[str] = Field(default_factory=list)
    required_evidence_ids: list[str] = Field(default_factory=list)
    required_evidence_retention: float = Field(ge=0, le=1)
    strategies: list[str] = Field(default_factory=list)
    fallback: bool = False
    fallback_reason: str | None = None


class ContextSnapshot(BaseModel):
    """确定性 Context Builder 的可持久化 Shadow 快照。"""

    version: str = "v1"
    incident: IncidentContext
    skill_id: str
    skill_version: str
    plan: list[str] = Field(default_factory=list)
    required_evidence_types: list[str] = Field(default_factory=list)
    missing_required_evidence: list[str] = Field(default_factory=list)
    items: list[ContextEvidence] = Field(default_factory=list)
    omitted_evidence_ids: list[str] = Field(default_factory=list)
    overflow: bool = False
    overflow_reasons: list[str] = Field(default_factory=list)
    estimated_tokens: int = Field(ge=0)
    estimated_chars: int = Field(ge=0)
    usage: BudgetUsage
    budget: ContextBudget


class SkillSelection(BaseModel):
    skill_id: str
    version: str
    manifest_sha256: str
    reason: str
    confidence: float = Field(ge=0, le=1)


class SupervisorPlan(BaseModel):
    """Supervisor 的结构化调度计划，专家只通过该契约交换信息。"""

    plan_id: str = Field(min_length=1, max_length=128)
    skill_id: str = Field(min_length=1, max_length=128)
    skill_version: str = Field(min_length=1, max_length=64)
    hypotheses: list[str] = Field(default_factory=list, max_length=16)
    selected_specialists: list[str] = Field(default_factory=list, max_length=16)
    specialist_tools: dict[str, str] = Field(default_factory=dict)
    required_evidence_types: list[str] = Field(default_factory=list, max_length=32)
    completion_conditions: list[str] = Field(default_factory=list, max_length=32)
    rationale: str = Field(default="", max_length=2_000)
    max_rounds: int = Field(default=1, ge=1, le=10)
    max_tool_calls: int = Field(default=12, ge=1, le=50)
    created_at: datetime = Field(default_factory=utcnow)


class SpecialistRequest(BaseModel):
    """专家子图输入契约；字段保持独立，避免传递完整对话历史。"""

    run_id: UUID
    incident: IncidentContext
    hypothesis_ids: list[str] = Field(default_factory=list, max_length=16)
    evidence_requirements: list[str] = Field(default_factory=list, max_length=32)
    allowed_tools: list[str] = Field(default_factory=list, max_length=32)
    window_start: datetime | None = None
    window_end: datetime | None = None
    deadline_at: datetime
    tool_budget: int = Field(default=4, ge=0, le=50)
    token_budget: int = Field(default=4_000, ge=0, le=100_000)
    attempt: int = Field(default=1, ge=1, le=10)
    trace_id: str | None = Field(default=None, pattern=r"^[0-9a-f]{32}$")
    trace_context: dict[str, str] = Field(default_factory=dict)


class SpecialistResult(BaseModel):
    """专家子图输出契约；证据必须通过统一 Evidence Schema 返回。"""

    agent_name: str = Field(min_length=1, max_length=128)
    agent_version: str = Field(default="v1", min_length=1, max_length=64)
    status: RunStatus = RunStatus.SUCCEEDED
    summary: str = Field(default="", max_length=4_000)
    evidence: list[Evidence] = Field(default_factory=list, max_length=64)
    missing_evidence: list[str] = Field(default_factory=list, max_length=32)
    conflicts: list[EvidenceConflict] = Field(default_factory=list, max_length=32)
    tool_invocation_ids: list[str] = Field(default_factory=list, max_length=64)
    tool_calls_used: int = Field(default=0, ge=0, le=50)
    token_usage: int = Field(default=0, ge=0, le=100_000)
    latency_ms: int = Field(default=0, ge=0, le=3_600_000)
    error_class: str | None = Field(default=None, max_length=128)
    error_code: str | None = Field(default=None, max_length=128)


class InvestigationControlState(BaseModel):
    """LangGraph 控制面状态；不保存大段原始日志和业务事实。"""

    thread_id: str = Field(min_length=1, max_length=128)
    graph_version: str = Field(min_length=1, max_length=128)
    mode: Literal["legacy", "langgraph"] = "langgraph"
    node: str = Field(default="start", min_length=1, max_length=128)
    round: int = Field(default=0, ge=0, le=10)
    max_rounds: int = Field(default=3, ge=1, le=10)
    tool_calls_used: int = Field(default=0, ge=0, le=50)
    token_usage: int = Field(default=0, ge=0, le=100_000)
    deadline_at: datetime | None = None
    selected_specialists: list[str] = Field(default_factory=list, max_length=16)
    evidence_ids: list[str] = Field(default_factory=list, max_length=1_000)
    conflict_ids: list[str] = Field(default_factory=list, max_length=128)
    missing_evidence: list[str] = Field(default_factory=list, max_length=64)
    checkpoint_id: str | None = Field(default=None, max_length=256)
    terminal_state: str = Field(default="RUNNING", min_length=1, max_length=64)
    stop_reason: str | None = Field(default=None, max_length=512)


class ActionProposal(BaseModel):
    """版本化动作提案；Agent 只能生成它，不能把它当成执行授权。"""

    proposal_id: UUID = Field(default_factory=uuid4)
    version: int = Field(default=1, ge=1, le=100)
    action_type: str = Field(min_length=1, max_length=128)
    target: str = Field(min_length=1, max_length=256)
    environment: str = Field(min_length=1, max_length=64)
    parameters: dict[str, Any] = Field(default_factory=dict)
    evidence_ids: list[str] = Field(default_factory=list, max_length=64)
    expected_outcome: str = Field(default="", max_length=2_000)
    risk_level: Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"] = "HIGH"
    preconditions: list[str] = Field(default_factory=list, max_length=32)
    rollback_plan: str = Field(default="", max_length=2_000)
    expires_at: datetime
    proposal_hash: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")

    def canonical_payload(self) -> dict[str, Any]:
        """返回不包含可变哈希字段的规范化内容，作为审批绑定和审计依据。"""
        return {
            "proposal_id": str(self.proposal_id),
            "version": self.version,
            "action_type": self.action_type,
            "target": self.target,
            "environment": self.environment,
            "parameters": self.parameters,
            "evidence_ids": sorted(set(self.evidence_ids)),
            "expected_outcome": self.expected_outcome,
            "risk_level": self.risk_level,
            "preconditions": self.preconditions,
            "rollback_plan": self.rollback_plan,
            "expires_at": self.expires_at.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        }

    def calculate_hash(self) -> str:
        """计算稳定 SHA-256；排序键和紧凑 JSON 保证跨进程结果一致。"""
        encoded = json.dumps(self.canonical_payload(), ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
        return hashlib.sha256(encoded).hexdigest()

    def with_hash(self) -> "ActionProposal":
        """返回带规范哈希的副本，便于写入 Core 前做绑定。"""
        return self.model_copy(update={"proposal_hash": self.calculate_hash()})

    def is_expired(self, now: datetime | None = None) -> bool:
        """判断提案是否已过期；统一按 UTC 比较，避免本地时区造成审批绕过。"""
        current = (now or utcnow()).astimezone(timezone.utc)
        return self.expires_at.astimezone(timezone.utc) <= current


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
    abstain_reason: str | None = Field(default=None, max_length=512)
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
    task_id: UUID | None = None
    fencing_token: int = Field(default=0, ge=0)
    verification_window_seconds: int = Field(default=30, ge=1, le=900)


class VerificationResult(BaseModel):
    recovered: bool
    command_succeeded: bool = True
    state_converged: bool = False
    slo_recovered: bool = False
    verification_window_seconds: int = Field(default=0, ge=0)
    observed_version: str
    error_rate: float = Field(ge=0, le=1)
    request_count: int = Field(ge=0)
    summary: str


class StageState(BaseModel):
    request: StartRunRequest
    plan: list[str] = Field(default_factory=list)
    supervisor_plan: SupervisorPlan | None = None
    results: list[InvestigationResult] = Field(default_factory=list)
    evidence: list[Evidence] = Field(default_factory=list)
    diagnosis: Diagnosis | None = None
    skill: SkillSelection | None = None
    conflicts: list[EvidenceConflict] = Field(default_factory=list)
    missing_required_evidence: list[str] = Field(default_factory=list)
    evidence_ledger_version: str = "v1"
    evidence_ids: list[str] = Field(default_factory=list)
    shadow_context: ContextSnapshot | None = None
    compressed_context: ContextSnapshot | None = None
    compression_report: CompressionReport | None = None
    action_proposal: ActionProposal | None = None
    tool_calls_used: int = 0
    token_usage: int = 0
    # graph_mode 标记本次调查由哪一种编排器产生；Core 只保存它用于恢复校验，
    # 不把 LangGraph 的内部 Channel 当成业务事实。
    graph_mode: Literal["legacy", "langgraph"] = "legacy"
    langgraph_checkpoint_id: str | None = None
    dynamic_graph_ref: str | None = None
    dynamic_shadow_report: dict[str, Any] | None = None
    dynamic_control: dict[str, Any] | None = None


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
    tenant_id: str = "default"
    incident_id: UUID | None = None
    severity: str = "SEV3"
    priority: int = 30
    task_type: str
    status: DurableTaskStatus
    input: dict[str, Any]
    current_stage: str
    attempt: int
    max_attempts: int
    available_at: datetime
    lease_owner: str | None = None
    lease_until: datetime | None = None
    fencing_token: int = 1
    degradation_level: str = "NORMAL"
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
