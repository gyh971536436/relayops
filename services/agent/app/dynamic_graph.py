"""阶段 4：有界、可恢复、可解释的 LangGraph 调查图。"""

from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone
from typing import Any, Literal, TypedDict

from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt
from pydantic import BaseModel

from .agents.base import specialist_call_key
from .gap import GapAnalysis, GapAnalyzer, GapInputs
from .graph import InvestigationGraph
from .evidence import EvidenceLedger
from .langgraph_checkpoint import LANGGRAPH_GRAPH_VERSION, PostgresCheckpointSaver, SQLiteCheckpointSaver
from .models import ActionProposal, Diagnosis, SpecialistRequest, StageState, StartRunRequest, SupervisorPlan
from .policy import PromptInjectionError, build_action_proposal
from .telemetry import metrics


class Hypothesis(BaseModel):
    hypothesis_id: str
    statement: str
    evidence_types: list[str]


class DynamicState(TypedDict, total=False):
    thread_id: str
    mode: str
    approval_mode: str
    node: str
    selected_skill: str
    plan: list[str]
    supervisor_plan: dict[str, Any]
    next_specialists: list[str]
    called_tool_keys: list[str]
    previous_missing_evidence: list[str]
    new_evidence_count: int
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
    action_proposal: dict[str, Any]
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
        saver: SQLiteCheckpointSaver | PostgresCheckpointSaver,
        *,
        max_rounds: int = 3,
        interrupt_after: list[str] | None = None,
    ) -> None:
        """用官方调查图节点组装有界 LangGraph，并把恢复状态交给 SQLite Checkpointer。"""
        if max_rounds < 1 or max_rounds > 10:
            raise ValueError("max_rounds must be between 1 and 10")
        self.legacy = legacy
        self.saver = saver
        self.max_rounds = max_rounds
        self.gap_analyzer = GapAnalyzer()
        self.graph = self._build().compile(
            checkpointer=saver,
            interrupt_after=interrupt_after,
            name="relayops-bounded-investigation",
        )

    def _build(self) -> StateGraph[DynamicState]:
        """声明 triage→诊断→审批的有界节点与条件边，限制调查轮次与动作权限。"""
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
        approval_mode: Literal["graph", "core"] = "graph",
        callback_url: str = "",
        callback_token: str = "",
        resume_existing: bool = False,
    ) -> DynamicRunResult:
        """启动或恢复动态调查。

        `approval_mode=core` 表示 Primary 只负责生成建议，写操作审批仍由 Core
        的 RemediationProposal 事实源负责，避免一次诊断产生两套审批状态。
        """
        thread_id = str(request.run_id)
        request = request.model_copy(update={
            "callback_url": callback_url or None,
            "callback_token": callback_token or None,
            "callback_required": bool(callback_url),
        })
        config = self._config(thread_id)
        existing_checkpoint = await self.saver.aget_tuple(config) if resume_existing else None
        existing_artifact = await self.saver.load_artifact(thread_id) if resume_existing else None
        if existing_checkpoint is not None and existing_artifact is not None:
            existing_values = existing_checkpoint.checkpoint.get("channel_values", {})
            existing_mode = existing_values.get("mode")
            if existing_mode and existing_mode != mode:
                raise ValueError(
                    f"existing LangGraph thread mode {existing_mode!r} is incompatible with requested {mode!r}"
                )
            saved_approval_mode = existing_values.get("approval_mode")
            if saved_approval_mode and saved_approval_mode != approval_mode:
                raise ValueError(
                    f"existing LangGraph approval mode {saved_approval_mode!r} is incompatible with requested {approval_mode!r}"
                )
        else:
            artifact = StageState(request=request)
            await self.saver.save_artifact(thread_id, artifact.model_dump(mode="json"))
        control: DynamicState = {
            "thread_id": thread_id,
            "mode": mode,
            "approval_mode": approval_mode,
            "node": "start",
            "round": 0,
            "max_rounds": self.max_rounds,
            "tool_calls_used": 0,
            "token_usage": 0,
            "deadline_unix": time.time() + request.limits.deadline_seconds,
            "terminal_state": "RUNNING",
        }
        async with asyncio.timeout(request.limits.deadline_seconds):
            result = await self.graph.ainvoke(None if existing_checkpoint is not None else control, config)
        return await self._result(thread_id, result)

    async def resume(self, thread_id: str, approval: dict[str, Any] | None = None) -> DynamicRunResult:
        """从审批中断点恢复图执行；审批事实必须带 approval_id 和提案哈希。"""
        if approval is not None:
            if not isinstance(approval, dict) or not approval.get("approval_id"):
                raise ValueError("approval_id is required; LangGraph is not the approval authority")
            checkpoint = await self.saver.aget_tuple(self._config(thread_id))
            values = checkpoint.checkpoint.get("channel_values", {}) if checkpoint else {}
            proposal_raw = values.get("action_proposal")
            if proposal_raw:
                proposal = ActionProposal.model_validate(proposal_raw)
                supplied_hash = approval.get("proposal_hash")
                # 兼容阶段 1 产生的旧 SQLite Checkpoint：客户端只传 approval_id 时，
                # 由已持久化提案补全哈希；新调用方应始终显式传入并由 Core 校验。
                if supplied_hash is None:
                    supplied_hash = proposal.proposal_hash or proposal.calculate_hash()
                    approval = dict(approval, proposal_hash=supplied_hash)
                if supplied_hash != proposal.calculate_hash() or supplied_hash != proposal.proposal_hash:
                    raise ValueError("approval proposal hash does not match the persisted proposal")
                decision = approval.get("decision")
                if decision is None:
                    decision = "APPROVED" if approval.get("approved") is True else "REJECTED"
                if decision not in {"APPROVED", "REJECTED"}:
                    raise ValueError("approval decision must be APPROVED or REJECTED")
                approval = dict(approval, decision=decision, approved=decision == "APPROVED")
        command: Command[Any] | None = Command(resume=approval) if approval is not None else None
        result = await self.graph.ainvoke(command, self._config(thread_id))
        return await self._result(thread_id, result)

    @staticmethod
    def _config(thread_id: str) -> dict[str, Any]:
        """把 run_id 映射为 LangGraph thread_id，并固定图版本恢复边界。"""
        return {"configurable": {"thread_id": thread_id, "graph_version": LANGGRAPH_GRAPH_VERSION}}

    async def _result(self, thread_id: str, control: dict[str, Any]) -> DynamicRunResult:
        """组装控制面状态与业务 Artifact，供 Shadow 比较和 Checkpoint 引用。"""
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
        """读取独立 Artifact Store 中的 StageState，避免把业务证据塞进 LangGraph Channel。"""
        raw = await self.saver.load_artifact(state["thread_id"])
        if raw is None:
            raise RuntimeError("dynamic artifact not initialized")
        return StageState.model_validate(raw)

    async def _save(self, state: DynamicState, artifact: StageState) -> None:
        """把官方阶段产物写回 Artifact Store，供后续节点和恢复使用。"""
        await self.saver.save_artifact(state["thread_id"], artifact.model_dump(mode="json"))

    async def _triage(self, state: DynamicState) -> DynamicState:
        """复用官方 PLAN 阶段选择 Skill，作为动态图的入口分流。"""
        artifact = await self._artifact(state)
        artifact = await self.legacy.run_stage(
            "PLAN", artifact,
            callback_url=artifact.request.callback_url or "",
            callback_token=artifact.request.callback_token or "",
        )
        await self._save(state, artifact)
        manifest = self.legacy.catalog.get(artifact.skill.skill_id) if artifact.skill else None
        supervisor_plan = artifact.supervisor_plan.model_dump(mode="json") if artifact.supervisor_plan else {}
        required = list(manifest.required_evidence_types) if manifest else []
        return {
            "node": "triage",
            "selected_skill": artifact.skill.skill_id if artifact.skill else "unknown",
            "plan": artifact.plan,
            "supervisor_plan": supervisor_plan,
            "next_specialists": list(supervisor_plan.get("selected_specialists", [])),
            "called_tool_keys": [],
            # 第一轮以前把全部 required evidence 作为缺口基线，才能判断本轮是否缩小了缺口集合。
            "previous_missing_evidence": required,
            "missing_evidence": required,
            "new_evidence_count": 0,
        }

    async def _generate_hypotheses(self, state: DynamicState) -> DynamicState:
        """按 Skill 生成有界假设，指导后续需要采集的证据类型。"""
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
        """把 Supervisor 的第一轮专家选择固化到 LangGraph 控制状态。"""
        plan = SupervisorPlan.model_validate(state.get("supervisor_plan", {}))
        return {
            "node": "plan_evidence",
            "plan": [plan.specialist_tools[name] for name in plan.selected_specialists],
            "next_specialists": list(plan.selected_specialists),
        }

    async def _parallel_specialists(self, state: DynamicState) -> DynamicState:
        """只执行本轮未调用的专家，并把结果追加到已有调查证据。"""
        artifact = await self._artifact(state)
        full_plan = SupervisorPlan.model_validate(state.get("supervisor_plan", {}))
        requested = list(state.get("next_specialists", []))
        called_keys = set(state.get("called_tool_keys", []))
        selected: list[str] = []
        for name in requested:
            tool_name = full_plan.specialist_tools.get(name)
            if not tool_name:
                continue
            key_request = artifact.request
            # 与 Specialist 内部完全相同的归一化输入，保证跨轮次和重启稳定去重。
            key = specialist_call_key(
                SpecialistRequest(
                    run_id=key_request.run_id,
                    incident=key_request.incident,
                    deadline_at=datetime.now(timezone.utc),
                ),
                specialist=name,
                tool_name=tool_name,
            )
            if key not in called_keys:
                selected.append(name)
        if selected:
            selected_plan = full_plan.model_copy(update={
                "selected_specialists": selected,
                "specialist_tools": {name: full_plan.specialist_tools[name] for name in selected},
            })
            request_for_round = artifact.request
            round_artifact = artifact.model_copy(update={
                "supervisor_plan": selected_plan,
                "plan": [selected_plan.specialist_tools[name] for name in selected],
                "request": request_for_round,
            })
            round_artifact = await self.legacy.run_stage(
                "INVESTIGATE", round_artifact,
                callback_url=artifact.request.callback_url or "",
                callback_token=artifact.request.callback_token or "",
            )
            # 动态补查不能覆盖上一轮结果；每个专家的稳定去重键保证只追加一次。
            existing_agents = {item.agent for item in artifact.results}
            merged_results = list(artifact.results) + [
                item for item in round_artifact.results if item.agent not in existing_agents
            ]
            artifact = round_artifact.model_copy(update={
                "results": merged_results,
                "supervisor_plan": full_plan,
                "plan": [full_plan.specialist_tools[name] for name in full_plan.selected_specialists],
            })
            for name in selected:
                called_keys.add(specialist_call_key(
                    SpecialistRequest(
                        run_id=artifact.request.run_id,
                        incident=artifact.request.incident,
                        deadline_at=datetime.now(timezone.utc),
                    ),
                    specialist=name,
                    tool_name=full_plan.specialist_tools[name],
                ))
        await self._save(state, artifact)
        return {
            "node": "parallel_specialists",
            "round": state.get("round", 0) + 1,
            "tool_calls_used": artifact.tool_calls_used,
            "token_usage": artifact.token_usage,
            "called_tool_keys": sorted(called_keys),
            "next_specialists": [],
        }

    async def _aggregate(self, state: DynamicState) -> DynamicState:
        """复用官方 AGGREGATE 阶段汇总证据、冲突与缺失项。"""
        previous_evidence_ids = set(state.get("evidence_ids", []))
        previous_missing = list(state.get("missing_evidence", []))
        artifact = await self._artifact(state)
        artifact = await self.legacy.run_stage(
            "AGGREGATE", artifact,
            callback_url=artifact.request.callback_url or "",
            callback_token=artifact.request.callback_token or "",
        )
        await self._save(state, artifact)
        return {
            "node": "aggregate",
            "evidence_ids": artifact.evidence_ids,
            "conflict_ids": [EvidenceLedger.conflict_id(item) for item in artifact.conflicts],
            "missing_evidence": artifact.missing_required_evidence,
            "previous_missing_evidence": previous_missing,
            "new_evidence_count": len(set(artifact.evidence_ids) - previous_evidence_ids),
        }

    async def _gap_analysis(self, state: DynamicState) -> DynamicState:
        """把 Evidence Ledger、进度和硬预算交给确定性 Gap Analyzer。"""
        artifact = await self._artifact(state)
        manifest = self.legacy.catalog.get(artifact.skill.skill_id) if artifact.skill else None
        if manifest is None:
            raise RuntimeError("gap analysis requires selected skill")
        missing = list(state.get("missing_evidence", []))
        called_keys = set(state.get("called_tool_keys", []))
        full_plan = SupervisorPlan.model_validate(state.get("supervisor_plan", {}))
        candidates: list[str] = []
        # Replan 可以从 Manifest 允许的专家集合中补充未选专家，但只针对缺失类型。
        for name in self.legacy.supervisor.ORDER:
            specialist = self.legacy.supervisor.specialists.get(name)
            if specialist is None or specialist.spec.evidence_type not in {item.lower() for item in missing}:
                continue
            tool_name = specialist.spec.tool_name
            if tool_name not in manifest.allowed_tools:
                continue
            key = specialist_call_key(
                SpecialistRequest(
                    run_id=artifact.request.run_id,
                    incident=artifact.request.incident,
                    deadline_at=datetime.now(timezone.utc),
                ),
                specialist=name,
                tool_name=tool_name,
            )
            if key not in called_keys:
                candidates.append(name)
        gap = self.gap_analyzer.analyze(GapInputs(
            required_evidence=tuple(manifest.required_evidence_types),
            present_evidence=tuple(item.source_type.lower() for item in artifact.evidence),
            previous_missing_evidence=tuple(state.get("previous_missing_evidence", manifest.required_evidence_types)),
            conflict_ids=tuple(state.get("conflict_ids", [])),
            new_evidence_count=int(state.get("new_evidence_count", 0)),
            candidate_specialists=tuple(candidates),
            round=int(state.get("round", 0)),
            max_rounds=int(state.get("max_rounds", self.max_rounds)),
            tool_calls_used=int(state.get("tool_calls_used", artifact.tool_calls_used)),
            max_tool_calls=min(artifact.request.limits.max_tool_calls, manifest.max_tool_calls),
            token_usage=int(state.get("token_usage", artifact.token_usage)),
            token_budget=min(artifact.request.limits.token_budget, manifest.token_budget),
            deadline_at=datetime.fromtimestamp(state.get("deadline_unix", 0), tz=timezone.utc),
        ))
        return {
            "node": "gap_analysis",
            "gap": gap.model_dump(),
            "stop_reason": gap.stop_reason or "",
            "next_specialists": candidates,
            "supervisor_plan": full_plan.model_dump(mode="json"),
        }

    @staticmethod
    def _route_gap(state: DynamicState) -> str:
        """根据缺口分析结果选择重规划、冲突处理或诊断节点。"""
        gap = GapAnalysis.model_validate(state.get("gap", {}))
        if gap.can_replan:
            return "replan"
        if gap.conflict_ids:
            return "resolve_conflict"
        return "diagnose"

    async def _replan(self, state: DynamicState) -> DynamicState:
        """只把缺失证据对应的未调用专家加入下一轮，不重复原始 Tool Call。"""
        metrics.inc("dynamic_graph_replan", "bounded")
        gap = GapAnalysis.model_validate(state.get("gap", {}))
        plan = SupervisorPlan.model_validate(state.get("supervisor_plan", {}))
        additions = [name for name in gap.candidate_specialists if name not in plan.selected_specialists]
        selected = list(plan.selected_specialists) + additions
        updated = plan.model_copy(update={
            "selected_specialists": selected,
            "specialist_tools": {
                name: self.legacy.supervisor.specialists[name].spec.tool_name
                for name in selected
            },
            "max_rounds": self.max_rounds,
        })
        return {
            "node": "replan",
            "supervisor_plan": updated.model_dump(mode="json"),
            "next_specialists": list(gap.candidate_specialists),
            "stop_reason": "",
        }

    async def _resolve_conflict(self, state: DynamicState) -> DynamicState:
        """证据冲突无法自动消解时弃权，避免模型在矛盾事实上下确定性结论。"""
        return {"node": "resolve_conflict", "terminal_state": "ABSTAIN", "stop_reason": "unresolved_conflict"}

    async def _diagnose(self, state: DynamicState) -> DynamicState:
        """复用官方 DIAGNOSE，并按冲突/缺失证据压低置信度或标记弃权。"""
        artifact = await self._artifact(state)
        artifact = await self.legacy.run_stage(
            "DIAGNOSE", artifact,
            callback_url=artifact.request.callback_url or "",
            callback_token=artifact.request.callback_token or "",
        )
        diagnosis = artifact.diagnosis
        if diagnosis is None:
            raise RuntimeError("diagnosis node returned no diagnosis")
        limitations = list(diagnosis.limitations)
        cap = 1.0
        stop_reason = state.get("stop_reason") or None
        if state.get("conflict_ids"):
            cap = 0.4
            stop_reason = stop_reason or "unresolved_conflict"
            limitations.append("abstained because evidence conflicts remain unresolved")
        elif state.get("missing_evidence"):
            cap = 0.5
            stop_reason = stop_reason or "missing_required_evidence"
            limitations.append("investigation stopped with missing required evidence")
        diagnosis = diagnosis.model_copy(update={
            "confidence": min(diagnosis.confidence, cap),
            "limitations": limitations,
            "abstain_reason": stop_reason if cap < 0.6 else None,
        })
        artifact = artifact.model_copy(update={"diagnosis": diagnosis})
        await self._save(state, artifact)
        terminal = "ABSTAIN" if state.get("conflict_ids") or (cap < 0.6 and stop_reason != "budget_exhausted") else (
            "PARTIAL_DIAGNOSIS" if cap < 0.6 else "DIAGNOSED"
        )
        return {"node": "diagnose", "diagnosis": diagnosis.model_dump(mode="json"), "terminal_state": terminal}

    async def _propose_action(self, state: DynamicState) -> DynamicState:
        """把诊断转换为版本化提案；风险和参数由策略代码决定，不信任模型文本。"""
        diagnosis = Diagnosis.model_validate(state["diagnosis"])
        artifact = await self._artifact(state)
        try:
            proposal = build_action_proposal(diagnosis, artifact.request.incident, artifact.evidence)
        except PromptInjectionError as exc:
            return {
                "node": "propose_action", "requires_approval": False,
                "terminal_state": "ABSTAIN", "stop_reason": "prompt_injection_detected",
                "action_proposal": {"error": str(exc)},
            }
        if proposal is None:
            return {"node": "propose_action", "requires_approval": False}
        await self._save(state, artifact.model_copy(update={"action_proposal": proposal}))
        return {
            "node": "propose_action", "requires_approval": True,
            "action_proposal": proposal.model_dump(mode="json"),
        }

    @staticmethod
    def _route_action(state: DynamicState) -> str:
        """图自持审批时中断；Core 持有审批事实时只收口建议。"""
        return (
            "approval_gate"
            if state.get("mode") == "primary"
            and state.get("approval_mode", "graph") == "graph"
            and state.get("requires_approval")
            else "complete"
        )

    async def _approval_gate(self, state: DynamicState) -> DynamicState:
        """中断图执行等待人工批准；中断本身不产生审批事实或执行副作用。"""
        metrics.inc("dynamic_graph_interrupt", "approval")
        proposal = ActionProposal.model_validate(state["action_proposal"])
        decision = interrupt({
            "kind": "approval_required",
            "thread_id": state["thread_id"],
            "approval_id": None,
            "proposal": proposal.model_dump(mode="json"),
            "proposal_hash": proposal.proposal_hash or proposal.calculate_hash(),
        })
        approved = bool(isinstance(decision, dict) and decision.get("decision") == "APPROVED")
        return {
            "node": "approval_gate",
            "approval": decision if isinstance(decision, dict) else {"approved": False},
            "terminal_state": "APPROVED" if approved else "REJECTED",
        }

    async def _complete(self, state: DynamicState) -> DynamicState:
        """收口动态调查并记录终态指标，供 Shadow 对比与质量门禁使用。"""
        terminal = state.get("terminal_state", "COMPLETE")
        if terminal == "RUNNING":
            terminal = "COMPLETE"
        metrics.inc("dynamic_graph_completed", terminal)
        return {"node": "complete", "terminal_state": terminal}


def compare_shadow(official: StageState, candidate: DynamicRunResult) -> ShadowComparison:
    """比较官方图与动态图的根因、引用和置信度，用于 Shadow 质量评估。"""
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
