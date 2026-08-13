"""四阶段 Agent 调查图和证据聚合边界。"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any, TypedDict

from .callbacks import CallbackSink
from .evidence import EvidenceLedger, ledger_from_results
from .governance import DeterministicPlanner, GovernedTools, InvocationContext, ToolCall
from .models import Diagnosis, Evidence, InvestigationResult, RunStatus, StageState, StartRunRequest, StepEvent
from .reasoner import DeterministicReasoner, Reasoner
from .skills import DeterministicSkillRouter, SkillCatalog, missing_required
from .tools import ToolRegistry, build_governed_tools


class GraphState(TypedDict, total=False):
    request: StartRunRequest
    plan: list[str]
    results: list[InvestigationResult]
    evidence: list[Evidence]
    evidence_ids: list[str]
    conflicts: list[dict[str, Any]]
    evidence_ledger_version: str
    diagnosis: Diagnosis


class InvestigationGraph:
    """协调 Specialist 调用，并生成有证据依据的诊断。"""
    def __init__(
        self,
        tools: ToolRegistry | GovernedTools,
        reasoner: Reasoner | None = None,
        *,
        catalog: SkillCatalog | None = None,
    ) -> None:
        self.tools = tools if isinstance(tools, GovernedTools) else build_governed_tools(tools)
        self.reasoner = reasoner or DeterministicReasoner()
        self.catalog = catalog or SkillCatalog()
        self.router = DeterministicSkillRouter()
        self.planner = DeterministicPlanner()
        self._sinks: dict[str, CallbackSink] = {}

    async def run(self, request: StartRunRequest) -> GraphState:
        """在请求 Deadline 内执行全部阶段并返回图状态。"""
        state = StageState(request=request)
        async with asyncio.timeout(request.limits.deadline_seconds):
            for stage in ("PLAN", "INVESTIGATE", "AGGREGATE", "DIAGNOSE"):
                state = await self.run_stage(
                    stage, state,
                    callback_url=request.callback_url or "",
                    callback_token=request.callback_token or "",
                )
        result: GraphState = {
            "request": request, "plan": state.plan, "results": state.results,
            "evidence": state.evidence, "evidence_ids": state.evidence_ids,
            "conflicts": [item.model_dump(mode="json") for item in state.conflicts],
            "evidence_ledger_version": state.evidence_ledger_version,
        }
        if state.diagnosis is not None:
            result["diagnosis"] = state.diagnosis
        return result

    async def run_stage(self, stage: str, state: StageState, *, callback_url: str, callback_token: str) -> StageState:
        """执行一个阶段，并发出结构化进度回调。"""
        request = state.request.model_copy(update={
            "callback_url": callback_url or None,
            "callback_token": callback_token or None,
            "callback_required": bool(callback_url),
        })
        key = str(request.run_id)
        self._sinks[key] = CallbackSink(request)
        try:
            if stage == "PLAN":
                selection = self.router.select(request.incident, self.catalog)
                manifest = self.catalog.get(selection.skill_id)
                plan = [call.tool_name for call in self.planner.plan(manifest.allowed_tools, request.incident)]
                await self._emit(request, StepEvent(
                    step_key="coordinator.plan", agent_name="coordinator", step_type="PLAN",
                    status=RunStatus.SUCCEEDED, summary=f"selected skill {selection.skill_id}@{selection.version}",
                    output={"skill": selection.model_dump(mode="json"), "tools": plan,
                            "required_evidence": manifest.required_evidence_types},
                ))
                return state.model_copy(update={"skill": selection, "plan": plan})
            if state.skill is None:
                raise ValueError("PLAN checkpoint with selected skill is required")
            manifest = self.catalog.get(state.skill.skill_id)
            if stage == "INVESTIGATE":
                calls = self.planner.plan(state.plan, request.incident)
                remaining_calls = max(0, min(request.limits.max_tool_calls, manifest.max_tool_calls) - state.tool_calls_used)
                deadline = datetime.now(timezone.utc) + timedelta(seconds=min(request.limits.deadline_seconds, manifest.deadline_seconds))
                invocation = InvocationContext(
                    run_id=request.run_id, task_id=request.task_id, skill_id=manifest.id, skill_version=manifest.version,
                    allowed_tools=frozenset(manifest.allowed_tools), deadline_at=deadline,
                    max_tool_calls=remaining_calls, token_budget=min(request.limits.token_budget, manifest.token_budget),
                    service_name=request.incident.service_name, environment=request.incident.environment,
                    trace_id=request.trace_id or str(request.run_id).replace("-", ""),
                )
                updates = await asyncio.gather(*(self._specialist(request, call, invocation) for call in calls))
                return state.model_copy(update={"results": updates, "tool_calls_used": state.tool_calls_used + invocation.calls_used,
                    "token_usage": state.token_usage + invocation.tokens_used})
            if stage == "AGGREGATE":
                ledger = ledger_from_results(state.results)
                evidence, conflicts = ledger.snapshot(), ledger.conflicts
                missing = missing_required(manifest, evidence)
                status = RunStatus.PARTIAL if missing or conflicts else RunStatus.SUCCEEDED
                await self._emit(request, StepEvent(
                    step_key="aggregator.evidence", agent_name="evidence_aggregator", step_type="AGGREGATE",
                    status=status, summary=f"validated {len(evidence)} evidence items; {len(conflicts)} conflicts",
                    output={"evidence_ids": [item.evidence_id for item in evidence],
                            "conflicts": [item.model_dump(mode="json") for item in conflicts], "missing_required": missing},
                ))
                return state.model_copy(update={"evidence": evidence, "evidence_ids": [item.evidence_id for item in evidence],
                    "evidence_ledger_version": ledger.version, "conflicts": conflicts, "missing_required_evidence": missing})
            if stage == "DIAGNOSE":
                partial = [item.agent for item in state.results if item.status != RunStatus.SUCCEEDED]
                diagnosis = await self.reasoner.diagnose(request.incident, state.evidence, partial, request)
                limitations = list(diagnosis.limitations)
                ledger = EvidenceLedger(state.evidence)
                invalid_citations = ledger.validate_citations(diagnosis.evidence_ids)
                if invalid_citations:
                    raise ValueError("diagnosis cited unknown evidence ids: " + ", ".join(invalid_citations))
                diagnosis = diagnosis.model_copy(update={"conflict_ids": ledger.conflict_ids()})
                if state.missing_required_evidence:
                    limitations.append("missing required evidence: " + ", ".join(state.missing_required_evidence))
                if state.conflicts:
                    limitations.append(f"{len(state.conflicts)} unresolved evidence conflict(s)")
                if limitations:
                    diagnosis = diagnosis.model_copy(update={
                        "confidence": min(diagnosis.confidence, 0.49),
                        "recommended_action": "request human input; do not propose a write action",
                        "limitations": limitations,
                        "proposed_tool": None,
                    })
                elif state.skill.skill_id == "release_regression" and diagnosis.confidence >= 0.8:
                    diagnosis = diagnosis.model_copy(update={"proposed_tool": "rollback_demo_deployment"})
                status = RunStatus.PARTIAL if partial or limitations else RunStatus.SUCCEEDED
                await self._emit(request, StepEvent(
                    step_key="coordinator.diagnosis", agent_name="coordinator", step_type="DIAGNOSIS",
                    status=status, summary=diagnosis.summary, output=diagnosis.model_dump(mode="json"),
                ))
                return state.model_copy(update={"diagnosis": diagnosis})
            raise ValueError(f"unsupported graph stage: {stage}")
        finally:
            self._sinks.pop(key, None)

    async def _emit(self, request: StartRunRequest, event: StepEvent) -> None:
        await self._sinks[str(request.run_id)].emit(event)

    async def _specialist(self, request: StartRunRequest, call: ToolCall, context: InvocationContext) -> InvestigationResult:
        try:
            invocation = await self.tools.invoke(call, context)
            analysis = await self.reasoner.analyze(call.agent_name, request.incident, invocation.evidence, request)
            result = InvestigationResult(
                agent=call.agent_name, summary=analysis.summary, confidence=analysis.confidence,
                evidence=invocation.evidence,
                remaining_questions=analysis.remaining_questions or ([] if invocation.evidence else [f"{call.tool_name} returned no evidence"]),
            )
        except Exception as exc:
            result = InvestigationResult(
                agent=call.agent_name, status=RunStatus.PARTIAL, summary=f"{call.tool_name} failed",
                confidence=0, remaining_questions=[str(exc)],
            )
        await self._emit(request, StepEvent(
            step_key=f"specialist.{call.agent_name}", agent_name=call.agent_name, step_type="READ_TOOL",
            status=result.status, summary=result.summary, output=result.model_dump(mode="json"),
        ))
        return result
