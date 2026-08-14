"""阶段 4：有界、可恢复、可解释的 LangGraph 调查图。"""

from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone
from typing import Any, Literal, TypedDict

from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt
from pydantic import BaseModel, Field

from .graph import InvestigationGraph
from .evidence import EvidenceLedger
from .langgraph_checkpoint import SQLiteCheckpointSaver
from .models import Diagnosis, StageState, StartRunRequest
from .telemetry import metrics


class Hypothesis(BaseModel):
    hypothesis_id: str
    statement: str
    evidence_types: list[str]


class GapAnalysis(BaseModel):
    sufficient: bool
    missing_evidence: list[str] = Field(default_factory=list)
    conflict_ids: list[str] = Field(default_factory=list)
    can_replan: bool = False
    stop_reason: str | None = None


class DynamicState(TypedDict, total=False):
    thread_id: str
    mode: str
    node: str
    selected_skill: str
    plan: list[str]
    hypotheses: list[dict[str, Any]]
    evidence_ids: list[str]
    conflict_ids: list[str]
    missing_evidence: list[str]
    round: int
    max_rounds: int
    tool_calls_used: int
    token_usage: int
    deadline_unix: float
    gap: dict[str, Any]
    diagnosis: dict[str, Any]
    requires_approval: bool
    approval: dict[str, Any]
    terminal_state: str
    stop_reason: str


class DynamicRunResult(BaseModel):
    thread_id: str
    checkpoint_id: str | None = None
    control: dict[str, Any]
    artifact: StageState


class ShadowComparison(BaseModel):
    same_root_cause: bool
    same_citations: bool
    confidence_delta: float
    candidate_rounds: int
    candidate_terminal_state: str
    checkpoint_id: str | None = None


class DynamicInvestigationGraph:
    """LangGraph 只编排 investigation；业务写入仍由 Core 完成。"""

    def __init__(
        self,
        legacy: InvestigationGraph,
        saver: SQLiteCheckpointSaver,
        *,
        max_rounds: int = 3,
        interrupt_after: list[str] | None = None,
    ) -> None:
        if max_rounds < 1 or max_rounds > 10:
            raise ValueError("max_rounds must be between 1 and 10")
        self.legacy = legacy
        self.saver = saver
        self.max_rounds = max_rounds
        self.graph = self._build().compile(
            checkpointer=saver,
            interrupt_after=interrupt_after,
            name="relayops-bounded-investigation",
        )

    def _build(self) -> StateGraph[DynamicState]:
        graph = StateGraph(DynamicState)
        graph.add_node("triage", self._triage)
        graph.add_node("generate_hypotheses", self._generate_hypotheses)
        graph.add_node("plan_evidence", self._plan_evidence)
        graph.add_node("parallel_specialists", self._parallel_specialists)
        graph.add_node("aggregate", self._aggregate)
        graph.add_node("gap_analysis", self._gap_analysis)
        graph.add_node("replan", self._replan)
        graph.add_node("resolve_conflict", self._resolve_conflict)
        graph.add_node("diagnose", self._diagnose)
        graph.add_node("propose_action", self._propose_action)
        graph.add_node("approval_gate", self._approval_gate)
        graph.add_node("complete", self._complete)
        graph.add_edge(START, "triage")
        graph.add_edge("triage", "generate_hypotheses")
        graph.add_edge("generate_hypotheses", "plan_evidence")
        graph.add_edge("plan_evidence", "parallel_specialists")
        graph.add_edge("parallel_specialists", "aggregate")
        graph.add_edge("aggregate", "gap_analysis")
        graph.add_conditional_edges("gap_analysis", self._route_gap, {
            "replan": "replan", "resolve_conflict": "resolve_conflict", "diagnose": "diagnose",
        })
        graph.add_edge("replan", "parallel_specialists")
        graph.add_edge("resolve_conflict", "diagnose")
        graph.add_edge("diagnose", "propose_action")
        graph.add_conditional_edges("propose_action", self._route_action, {
            "approval_gate": "approval_gate", "complete": "complete",
        })
        graph.add_edge("approval_gate", "complete")
        graph.add_edge("complete", END)
        return graph

    async def run(
        self,
        request: StartRunRequest,
        *,
        mode: Literal["shadow", "primary"] = "shadow",
        callback_url: str = "",
        callback_token: str = "",
    ) -> DynamicRunResult:
        thread_id = str(request.run_id)
        request = request.model_copy(update={
            "callback_url": callback_url or None,
            "callback_token": callback_token or None,
            "callback_required": bool(callback_url),
        })
        artifact = StageState(request=request)
        await self.saver.save_artifact(thread_id, artifact.model_dump(mode="json"))
        control: DynamicState = {
            "thread_id": thread_id,
            "mode": mode,
            "node": "start",
            "round": 0,
            "max_rounds": self.max_rounds,
            "tool_calls_used": 0,
            "token_usage": 0,
            "deadline_unix": time.time() + request.limits.deadline_seconds,
            "terminal_state": "RUNNING",
        }
        async with asyncio.timeout(request.limits.deadline_seconds):
            result = await self.graph.ainvoke(control, self._config(thread_id))
        return await self._result(thread_id, result)

    async def resume(self, thread_id: str, approval: dict[str, Any] | None = None) -> DynamicRunResult:
        command: Command[Any] | None = Command(resume=approval) if approval is not None else None
        result = await self.graph.ainvoke(command, self._config(thread_id))
        return await self._result(thread_id, result)

    @staticmethod
    def _config(thread_id: str) -> dict[str, Any]:
        return {"configurable": {"thread_id": thread_id}}

    async def _result(self, thread_id: str, control: dict[str, Any]) -> DynamicRunResult:
        raw = await self.saver.load_artifact(thread_id)
        if raw is None:
            raise RuntimeError("dynamic graph artifact is missing")
        checkpoint = await self.saver.aget_tuple(self._config(thread_id))
        checkpoint_id = checkpoint.config["configurable"].get("checkpoint_id") if checkpoint else None
        return DynamicRunResult(
            thread_id=thread_id,
            checkpoint_id=checkpoint_id,
            control=control,
            artifact=StageState.model_validate(raw),
        )

    async def _artifact(self, state: DynamicState) -> StageState:
        raw = await self.saver.load_artifact(state["thread_id"])
        if raw is None:
            raise RuntimeError("dynamic artifact not initialized")
        return StageState.model_validate(raw)

    async def _save(self, state: DynamicState, artifact: StageState) -> None:
        await self.saver.save_artifact(state["thread_id"], artifact.model_dump(mode="json"))

    async def _triage(self, state: DynamicState) -> DynamicState:
        artifact = await self._artifact(state)
        artifact = await self.legacy.run_stage("PLAN", artifact, callback_url="", callback_token="")
        await self._save(state, artifact)
        return {"node": "triage", "selected_skill": artifact.skill.skill_id if artifact.skill else "unknown", "plan": artifact.plan}

    async def _generate_hypotheses(self, state: DynamicState) -> DynamicState:
        skill = state.get("selected_skill", "generic_investigation")
        mapping = {
            "release_regression": ("bad_release", "A recent deployment caused the regression", ["deployment", "metric", "log"]),
            "database_pool_saturation": ("pool_saturation", "Database connection pool saturation is limiting requests", ["metric", "log"]),
            "dependency_failure": ("dependency_failure", "An upstream dependency is unavailable", ["metric", "log"]),
        }
        key, statement, evidence_types = mapping.get(skill, ("unknown", "The incident requires evidence-driven triage", ["metric", "log"]))
        hypothesis = Hypothesis(hypothesis_id=key, statement=statement, evidence_types=evidence_types)
        return {"node": "generate_hypotheses", "hypotheses": [hypothesis.model_dump()]}

    async def _plan_evidence(self, state: DynamicState) -> DynamicState:
        return {"node": "plan_evidence", "plan": list(state.get("plan", []))}

    async def _parallel_specialists(self, state: DynamicState) -> DynamicState:
        artifact = await self._artifact(state)
        artifact = await self.legacy.run_stage("INVESTIGATE", artifact, callback_url="", callback_token="")
        await self._save(state, artifact)
        return {
            "node": "parallel_specialists",
            "round": state.get("round", 0) + 1,
            "tool_calls_used": artifact.tool_calls_used,
            "token_usage": artifact.token_usage,
        }

    async def _aggregate(self, state: DynamicState) -> DynamicState:
        artifact = await self._artifact(state)
        artifact = await self.legacy.run_stage("AGGREGATE", artifact, callback_url="", callback_token="")
        await self._save(state, artifact)
        return {
            "node": "aggregate",
            "evidence_ids": artifact.evidence_ids,
            "conflict_ids": [EvidenceLedger.conflict_id(item) for item in artifact.conflicts],
            "missing_evidence": artifact.missing_required_evidence,
        }

    async def _gap_analysis(self, state: DynamicState) -> DynamicState:
        missing, conflicts = state.get("missing_evidence", []), state.get("conflict_ids", [])
        artifact = await self._artifact(state)
        within_budget = (
            state.get("round", 0) < state.get("max_rounds", self.max_rounds)
            and state.get("tool_calls_used", 0) < artifact.request.limits.max_tool_calls
            and state.get("token_usage", 0) < artifact.request.limits.token_budget
            and time.time() < state.get("deadline_unix", 0)
        )
        stop_reason = None
        if (missing or conflicts) and not within_budget:
            stop_reason = "investigation budget or deadline exhausted"
        gap = GapAnalysis(
            sufficient=not missing and not conflicts,
            missing_evidence=missing,
            conflict_ids=conflicts,
            can_replan=bool(missing and within_budget),
            stop_reason=stop_reason,
        )
        return {"node": "gap_analysis", "gap": gap.model_dump(), "stop_reason": stop_reason or ""}

    @staticmethod
    def _route_gap(state: DynamicState) -> str:
        gap = GapAnalysis.model_validate(state.get("gap", {}))
        if gap.can_replan:
            return "replan"
        if gap.conflict_ids:
            return "resolve_conflict"
        return "diagnose"

    async def _replan(self, state: DynamicState) -> DynamicState:
        metrics.inc("dynamic_graph_replan", "bounded")
        return {"node": "replan"}

    async def _resolve_conflict(self, state: DynamicState) -> DynamicState:
        return {"node": "resolve_conflict", "terminal_state": "ABSTAIN", "stop_reason": "unresolved evidence conflict"}

    async def _diagnose(self, state: DynamicState) -> DynamicState:
        artifact = await self._artifact(state)
        artifact = await self.legacy.run_stage("DIAGNOSE", artifact, callback_url="", callback_token="")
        diagnosis = artifact.diagnosis
        if diagnosis is None:
            raise RuntimeError("diagnosis node returned no diagnosis")
        limitations = list(diagnosis.limitations)
        cap = 1.0
        if state.get("conflict_ids"):
            cap = 0.4
            limitations.append("abstained because evidence conflicts remain unresolved")
        elif state.get("missing_evidence"):
            cap = 0.5
            limitations.append("investigation stopped with missing required evidence")
        diagnosis = diagnosis.model_copy(update={"confidence": min(diagnosis.confidence, cap), "limitations": limitations})
        artifact = artifact.model_copy(update={"diagnosis": diagnosis})
        await self._save(state, artifact)
        terminal = "ABSTAIN" if cap < 0.6 else "DIAGNOSED"
        return {"node": "diagnose", "diagnosis": diagnosis.model_dump(mode="json"), "terminal_state": terminal}

    async def _propose_action(self, state: DynamicState) -> DynamicState:
        diagnosis = Diagnosis.model_validate(state["diagnosis"])
        return {"node": "propose_action", "requires_approval": bool(diagnosis.proposed_tool)}

    @staticmethod
    def _route_action(state: DynamicState) -> str:
        return "approval_gate" if state.get("mode") == "primary" and state.get("requires_approval") else "complete"

    async def _approval_gate(self, state: DynamicState) -> DynamicState:
        metrics.inc("dynamic_graph_interrupt", "approval")
        decision = interrupt({
            "kind": "approval_required",
            "thread_id": state["thread_id"],
            "proposed_tool": state.get("diagnosis", {}).get("proposed_tool"),
        })
        approved = bool(isinstance(decision, dict) and decision.get("approved"))
        return {
            "node": "approval_gate",
            "approval": decision if isinstance(decision, dict) else {"approved": False},
            "terminal_state": "APPROVED" if approved else "REJECTED",
        }

    async def _complete(self, state: DynamicState) -> DynamicState:
        terminal = state.get("terminal_state", "COMPLETE")
        if terminal == "RUNNING":
            terminal = "COMPLETE"
        metrics.inc("dynamic_graph_completed", terminal)
        return {"node": "complete", "terminal_state": terminal}


def compare_shadow(official: StageState, candidate: DynamicRunResult) -> ShadowComparison:
    if official.diagnosis is None or candidate.artifact.diagnosis is None:
        raise ValueError("both official and candidate diagnoses are required")
    left, right = official.diagnosis, candidate.artifact.diagnosis
    return ShadowComparison(
        same_root_cause=left.root_cause_hypothesis == right.root_cause_hypothesis,
        same_citations=set(left.evidence_ids) == set(right.evidence_ids),
        confidence_delta=round(right.confidence - left.confidence, 6),
        candidate_rounds=int(candidate.control.get("round", 0)),
        candidate_terminal_state=str(candidate.control.get("terminal_state", "unknown")),
        checkpoint_id=candidate.checkpoint_id,
    )
