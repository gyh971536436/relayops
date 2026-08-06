from __future__ import annotations

import asyncio
import operator
from typing import Annotated, Any, TypedDict

from langgraph.graph import END, START, StateGraph

from .callbacks import CallbackSink
from .models import (
    Diagnosis,
    Evidence,
    InvestigationResult,
    RunStatus,
    StartRunRequest,
    StepEvent,
)
from .reasoner import DeterministicReasoner, Reasoner
from .tools import ToolRegistry


class GraphState(TypedDict, total=False):
    request: StartRunRequest
    plan: list[str]
    results: Annotated[list[InvestigationResult], operator.add]
    evidence: list[Evidence]
    diagnosis: Diagnosis


class InvestigationGraph:
    def __init__(self, tools: ToolRegistry, reasoner: Reasoner | None = None) -> None:
        self.tools = tools
        self.reasoner = reasoner or DeterministicReasoner()
        builder = StateGraph(GraphState)
        builder.add_node("coordinator", self._coordinate)
        builder.add_node("metrics_agent", self._metrics)
        builder.add_node("logs_agent", self._logs)
        builder.add_node("deploy_agent", self._deploy)
        builder.add_node("runbook_agent", self._runbook)
        builder.add_node("evidence_aggregator", self._aggregate)
        builder.add_node("diagnose", self._diagnose)
        builder.add_edge(START, "coordinator")
        for specialist in ("metrics_agent", "logs_agent", "deploy_agent", "runbook_agent"):
            builder.add_edge("coordinator", specialist)
        builder.add_edge(
            ["metrics_agent", "logs_agent", "deploy_agent", "runbook_agent"],
            "evidence_aggregator",
        )
        builder.add_edge("evidence_aggregator", "diagnose")
        builder.add_edge("diagnose", END)
        self.graph = builder.compile()
        self._sinks: dict[str, CallbackSink] = {}

    async def run(self, request: StartRunRequest) -> GraphState:
        key = str(request.run_id)
        self._sinks[key] = CallbackSink(request)
        try:
            async with asyncio.timeout(request.limits.deadline_seconds):
                return await self.graph.ainvoke({"request": request, "results": []})
        finally:
            self._sinks.pop(key, None)

    async def _emit(self, request: StartRunRequest, event: StepEvent) -> None:
        await self._sinks[str(request.run_id)].emit(event)

    async def _coordinate(self, state: GraphState) -> dict[str, Any]:
        request = state["request"]
        plan = ["metrics_agent", "logs_agent", "deploy_agent", "runbook_agent"]
        await self._emit(request, StepEvent(
            step_key="coordinator.plan", agent_name="coordinator", step_type="PLAN",
            status=RunStatus.SUCCEEDED, summary="并行调查指标、日志、发布记录和 Runbook",
            output={"selected_agents": plan, "deadline_seconds": request.limits.deadline_seconds},
        ))
        return {"plan": plan}

    async def _specialist(
        self,
        state: GraphState,
        *,
        name: str,
        tool_name: str,
        call: Any,
    ) -> dict[str, Any]:
        request = state["request"]
        try:
            evidence = await call()
            analysis = await self.reasoner.analyze(name, request.incident, evidence)
            result = InvestigationResult(
                agent=name,
                summary=analysis.summary,
                confidence=analysis.confidence,
                evidence=evidence,
                remaining_questions=analysis.remaining_questions or ([] if evidence else [f"{tool_name} returned no evidence"]),
            )
        except Exception as exc:  # branch failure becomes partial evidence, not a whole-run crash
            result = InvestigationResult(
                agent=name, status=RunStatus.PARTIAL, summary=f"{tool_name} 查询失败",
                confidence=0, remaining_questions=[str(exc)],
            )
        await self._emit(request, StepEvent(
            step_key=f"specialist.{name}", agent_name=name, step_type="READ_TOOL",
            status=result.status, summary=result.summary,
            output=result.model_dump(mode="json"),
        ))
        return {"results": [result]}

    async def _metrics(self, state: GraphState) -> dict[str, Any]:
        incident = state["request"].incident
        return await self._specialist(state, name="metrics", tool_name="query_metrics", call=lambda: self.tools.query_metrics(incident))

    async def _logs(self, state: GraphState) -> dict[str, Any]:
        incident = state["request"].incident
        return await self._specialist(state, name="logs", tool_name="query_logs", call=lambda: self.tools.query_logs(incident))

    async def _deploy(self, state: GraphState) -> dict[str, Any]:
        incident = state["request"].incident
        return await self._specialist(state, name="deploy", tool_name="query_deployments", call=lambda: self.tools.query_deployments(incident))

    async def _runbook(self, state: GraphState) -> dict[str, Any]:
        incident = state["request"].incident
        query = f"{incident.service_name} release regression errors rollback region currency"
        return await self._specialist(state, name="runbook", tool_name="search_runbooks", call=lambda: self.tools.search_runbooks(incident, query))

    async def _aggregate(self, state: GraphState) -> dict[str, Any]:
        request = state["request"]
        by_id: dict[str, Evidence] = {}
        for result in state.get("results", []):
            for item in result.evidence + result.counter_evidence:
                by_id[item.evidence_id] = item
        evidence = list(by_id.values())
        await self._emit(request, StepEvent(
            step_key="aggregator.evidence", agent_name="evidence_aggregator", step_type="AGGREGATE",
            status=RunStatus.SUCCEEDED, summary=f"已校验并绑定 {len(evidence)} 条证据来源",
            output={"evidence_ids": list(by_id)},
        ))
        return {"evidence": evidence}

    async def _diagnose(self, state: GraphState) -> dict[str, Any]:
        request = state["request"]
        evidence = state.get("evidence", [])
        partial = [item.agent for item in state.get("results", []) if item.status != RunStatus.SUCCEEDED]
        diagnosis = await self.reasoner.diagnose(request.incident, evidence, partial)
        await self._emit(request, StepEvent(
            step_key="coordinator.diagnosis", agent_name="coordinator", step_type="DIAGNOSIS",
            status=RunStatus.PARTIAL if partial else RunStatus.SUCCEEDED,
            summary=diagnosis.summary, output=diagnosis.model_dump(mode="json"),
        ))
        return {"diagnosis": diagnosis}
