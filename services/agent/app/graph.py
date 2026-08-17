"""四阶段 Agent 调查图和证据聚合边界。"""

from __future__ import annotations

import asyncio
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Any, TypedDict

from .callbacks import CallbackSink
from .agents.supervisor import Supervisor
from .budget import context_budget
from .compression import ContextCompressor, context_items_to_evidence
from .context_builder import ContextBuilder
from .evidence import EvidenceLedger, ledger_from_results
from .governance import DeterministicPlanner, GovernedTools, InvocationContext, ToolCall
from .harness import AgentHarness, HarnessError, HarnessErrorClass, HarnessEvent
from .models import CompressionReport, ContextSnapshot, Diagnosis, Evidence, InvestigationResult, RunStatus, StageState, StartRunRequest, StepEvent
from .reasoner import DeterministicReasoner, Reasoner
from .resilience import ResiliencePolicy, ResilientToolExecutor
from .skills import DeterministicSkillRouter, SkillCatalog, missing_required
from .telemetry import metrics, stable_hash
from .tools import ToolRegistry, build_governed_tools


class GraphState(TypedDict, total=False):
    request: StartRunRequest
    plan: list[str]
    results: list[InvestigationResult]
    evidence: list[Evidence]
    evidence_ids: list[str]
    conflicts: list[dict[str, Any]]
    evidence_ledger_version: str
    shadow_context: ContextSnapshot
    compressed_context: ContextSnapshot
    compression_report: CompressionReport
    diagnosis: Diagnosis


class InvestigationGraph:
    """协调 Specialist 调用，并生成有证据依据的诊断。"""
    def __init__(
        self,
        tools: ToolRegistry | GovernedTools,
        reasoner: Reasoner | None = None,
        *,
        catalog: SkillCatalog | None = None,
        context_compression_enabled: bool | None = None,
        compressor: ContextCompressor | None = None,
        harness: AgentHarness | None = None,
    ) -> None:
        """组装治理工具、Harness、Skill Catalog 与 Reasoner，构成官方四阶段调查图。"""
        self.tools = tools if isinstance(tools, GovernedTools) else build_governed_tools(tools)
        self.harness = harness or AgentHarness(
            self.tools,
            resilience=ResilientToolExecutor(ResiliencePolicy(
                max_concurrency=max(1, int(os.getenv("AGENT_TOOL_CONCURRENCY", "8"))),
                failure_threshold=max(1, int(os.getenv("AGENT_TOOL_CIRCUIT_FAILURES", "3"))),
                recovery_seconds=max(0.1, float(os.getenv("AGENT_TOOL_CIRCUIT_RECOVERY", "5"))),
                cache_ttl_seconds=max(0.0, float(os.getenv("AGENT_TOOL_CACHE_TTL", "2"))),
                max_cache_entries=max(1, int(os.getenv("AGENT_TOOL_CACHE_ENTRIES", "1024"))),
            )),
        )
        self.reasoner = reasoner or DeterministicReasoner()
        self.catalog = catalog or SkillCatalog()
        self.router = DeterministicSkillRouter()
        self.planner = DeterministicPlanner()
        self.supervisor = Supervisor()
        self.context_builder = ContextBuilder()
        self.compressor = compressor or ContextCompressor()
        self.context_compression_enabled = (
            context_compression_enabled
            if context_compression_enabled is not None
            else os.getenv("AGENT_CONTEXT_COMPRESSION_ENABLED", "false").lower() in {"1", "true", "yes"}
        )
        self._sinks: dict[str, CallbackSink] = {}
        self._specialist_limit = max(1, int(os.getenv("AGENT_SPECIALIST_CONCURRENCY", "4")))
        self._provider_semaphore = asyncio.Semaphore(max(1, int(os.getenv("AGENT_PROVIDER_CONCURRENCY", "8"))))

    async def run(self, request: StartRunRequest, *, cancel_event: asyncio.Event | None = None) -> GraphState:
        """在请求 Deadline 内执行全部阶段并返回图状态。"""
        started = time.monotonic()
        metrics.inc("agent_run_started", "all")
        state = StageState(request=request)
        try:
            async with asyncio.timeout(request.limits.deadline_seconds):
                for stage in ("PLAN", "INVESTIGATE", "AGGREGATE", "DIAGNOSE"):
                    state = await self.run_stage(
                        stage, state,
                        callback_url=request.callback_url or "",
                        callback_token=request.callback_token or "",
                        cancel_event=cancel_event,
                    )
        finally:
            metrics.observe("run_duration_ms", (time.monotonic() - started) * 1000, "all")
        result: GraphState = {
            "request": request, "plan": state.plan, "results": state.results,
            "evidence": state.evidence, "evidence_ids": state.evidence_ids,
            "conflicts": [item.model_dump(mode="json") for item in state.conflicts],
            "evidence_ledger_version": state.evidence_ledger_version,
            "shadow_context": state.shadow_context,
            "compressed_context": state.compressed_context,
            "compression_report": state.compression_report,
        }
        if state.diagnosis is not None:
            result["diagnosis"] = state.diagnosis
        return result

    async def run_stage(
        self,
        stage: str,
        state: StageState,
        *,
        callback_url: str,
        callback_token: str,
        cancel_event: asyncio.Event | None = None,
        parent_deadline_at: datetime | None = None,
    ) -> StageState:
        """执行一个阶段，并发出结构化进度回调。"""
        request = state.request.model_copy(update={
            "callback_url": callback_url or None,
            "callback_token": callback_token or None,
            "callback_required": bool(callback_url),
        })
        key = str(request.run_id)
        self._sinks[key] = CallbackSink(request)
        stage_started = time.monotonic()
        metrics.inc("agent_stage_started", stage)
        try:
            if cancel_event is not None and cancel_event.is_set():
                raise asyncio.CancelledError("agent run cancelled")
            if stage == "PLAN":
                selection = self.router.select(request.incident, self.catalog)
                manifest = self.catalog.get(selection.skill_id)
                supervisor_plan = self.supervisor.plan(request, manifest)
                plan = [supervisor_plan.specialist_tools[name] for name in supervisor_plan.selected_specialists]
                await self._emit(request, StepEvent(
                    step_key="coordinator.plan", agent_name="coordinator", step_type="PLAN",
                    status=RunStatus.SUCCEEDED, summary=f"selected skill {selection.skill_id}@{selection.version}",
                    output={"skill": selection.model_dump(mode="json"), "tools": plan,
                            "required_evidence": manifest.required_evidence_types,
                            "supervisor_plan": supervisor_plan.model_dump(mode="json")},
                ))
                return state.model_copy(update={"skill": selection, "plan": plan, "supervisor_plan": supervisor_plan})
            if state.skill is None:
                raise ValueError("PLAN checkpoint with selected skill is required")
            manifest = self.catalog.get(state.skill.skill_id)
            if stage == "INVESTIGATE":
                supervisor_plan = state.supervisor_plan or self.supervisor.plan(request, manifest)
                supervisor_plan = self.supervisor.apply_degradation(supervisor_plan, request)
                remaining_calls = max(0, min(request.limits.max_tool_calls, manifest.max_tool_calls) - state.tool_calls_used)
                deadline = datetime.now(timezone.utc) + timedelta(seconds=min(request.limits.deadline_seconds, manifest.deadline_seconds))
                if parent_deadline_at is not None:
                    if parent_deadline_at.tzinfo is None:
                        parent_deadline_at = parent_deadline_at.replace(tzinfo=timezone.utc)
                    deadline = min(deadline, parent_deadline_at)
                invocation = InvocationContext(
                    run_id=request.run_id, task_id=request.task_id, skill_id=manifest.id, skill_version=manifest.version,
                    allowed_tools=frozenset(manifest.allowed_tools), deadline_at=deadline,
                    max_tool_calls=remaining_calls,
                    # StageState 会在动态补查轮次间累计消耗，不能给每一轮重新发满额 Token。
                    token_budget=max(0, min(request.limits.token_budget, manifest.token_budget) - state.token_usage),
                    service_name=request.incident.service_name, environment=request.incident.environment,
                    trace_id=request.trace_id or str(request.run_id).replace("-", ""), stage="INVESTIGATE",
                )
                # 每个专家本阶段只执行一个工具；Supervisor 已按请求和 Skill 预算裁剪。
                supervisor_plan = supervisor_plan.model_copy(update={
                    "selected_specialists": supervisor_plan.selected_specialists[:remaining_calls],
                    "specialist_tools": {
                        name: supervisor_plan.specialist_tools[name]
                        for name in supervisor_plan.selected_specialists[:remaining_calls]
                    },
                })
                specialist_results = await self.supervisor.execute(
                    supervisor_plan,
                    request,
                    harness=self.harness,
                    context=invocation,
                    reasoner=self.reasoner,
                    cancel_event=cancel_event,
                    parent_deadline_at=parent_deadline_at,
                    after_tool_call=lambda event: self._emit_harness_event(request, event),
                )
                completed: list[InvestigationResult] = []
                for item in specialist_results:
                    result = InvestigationResult(
                        agent=item.agent_name,
                        status=item.status,
                        summary=item.summary,
                        confidence=0.9 if item.status == RunStatus.SUCCEEDED and item.evidence else 0.0,
                        evidence=item.evidence,
                        remaining_questions=item.missing_evidence or ([] if item.evidence else [item.error_code or "specialist returned no evidence"]),
                    )
                    completed.append(result)
                    await self._emit(request, StepEvent(
                        step_key=f"specialist.{item.agent_name}", agent_name=item.agent_name, step_type="READ_TOOL",
                        status=result.status, summary=result.summary,
                        output=item.model_dump(mode="json"),
                    ))
                return state.model_copy(update={"results": completed, "tool_calls_used": state.tool_calls_used + invocation.calls_used,
                    "token_usage": state.token_usage + invocation.tokens_used, "supervisor_plan": supervisor_plan})
            if stage == "AGGREGATE":
                ledger = ledger_from_results(state.results)
                evidence, conflicts = ledger.snapshot(), ledger.conflicts
                if conflicts:
                    metrics.inc("agent_evidence_conflicts", "present")
                    metrics.observe("evidence_conflict_count", len(conflicts), "aggregate")
                missing = missing_required(manifest, evidence)
                status = RunStatus.PARTIAL if missing or conflicts else RunStatus.SUCCEEDED
                await self._emit(request, StepEvent(
                    step_key="aggregator.evidence", agent_name="evidence_aggregator", step_type="AGGREGATE",
                    status=status, summary=f"validated {len(evidence)} evidence items; {len(conflicts)} conflicts",
                    output={"evidence_ids": [item.evidence_id for item in evidence],
                            "conflicts": [item.model_dump(mode="json") for item in conflicts], "missing_required": missing},
                ))
                shadow_context = self.context_builder.build(
                    incident=request.incident,
                    manifest=manifest,
                    plan=state.plan,
                    evidence=evidence,
                    conflicts=conflicts,
                    missing_required_evidence=missing,
                    budget=context_budget(
                        request.limits,
                        skill_token_budget=manifest.token_budget,
                        skill_max_tool_calls=manifest.max_tool_calls,
                    ),
                )
                context_status = RunStatus.PARTIAL if shadow_context.overflow else RunStatus.SUCCEEDED
                await self._emit(request, StepEvent(
                    step_key="context.shadow", agent_name="context_builder", step_type="CONTEXT_BUILD",
                    status=context_status,
                    summary=f"built shadow context with {len(shadow_context.items)} evidence items",
                    output={
                        "version": shadow_context.version,
                        "estimated_tokens": shadow_context.estimated_tokens,
                        "estimated_chars": shadow_context.estimated_chars,
                        "usage": shadow_context.usage.model_dump(mode="json"),
                        "budget": shadow_context.budget.model_dump(mode="json"),
                        "evidence_ids": [item.evidence_id for item in shadow_context.items],
                        "omitted_evidence_ids": shadow_context.omitted_evidence_ids,
                        "overflow": shadow_context.overflow,
                        "overflow_reasons": shadow_context.overflow_reasons,
                        "trace": {
                            "trace_id": request.trace_id or str(request.run_id).replace("-", ""),
                            "span_id": stable_hash({"run_id": str(request.run_id), "event": "context.shadow"})[:16],
                            "parent_span_id": stable_hash({"run_id": str(request.run_id), "event": "stage.AGGREGATE"})[:16],
                            "input_sha256": stable_hash([item.evidence_id for item in evidence]),
                        },
                    },
                ))
                metrics.observe("context_tokens", shadow_context.estimated_tokens, "shadow")
                metrics.observe("context_evidence_items", len(shadow_context.items), "shadow")
                compressed_context = None
                compression_report = None
                try:
                    compressed_context, compression_report = self.compressor.compress(shadow_context)
                    await self._emit(request, StepEvent(
                        step_key="context.compression", agent_name="context_builder", step_type="CONTEXT_COMPRESS",
                        status=RunStatus.SUCCEEDED,
                        summary=f"compressed context {compression_report.original_tokens}→{compression_report.compressed_tokens} tokens",
                        output=compression_report.model_dump(mode="json") | {"trace": {
                            "trace_id": request.trace_id or str(request.run_id).replace("-", ""),
                            "span_id": stable_hash({"run_id": str(request.run_id), "event": "context.compression"})[:16],
                            "parent_span_id": stable_hash({"run_id": str(request.run_id), "event": "context.shadow"})[:16],
                            "input_sha256": stable_hash([item.evidence_id for item in shadow_context.items]),
                        }},
                    ))
                    metrics.observe("context_tokens", compression_report.compressed_tokens, "compressed")
                    metrics.observe("context_compression_ratio", compression_report.compression_ratio, "all")
                except Exception as exc:
                    compression_report = CompressionReport(
                        original_tokens=shadow_context.estimated_tokens,
                        compressed_tokens=shadow_context.estimated_tokens,
                        original_chars=shadow_context.estimated_chars,
                        compressed_chars=shadow_context.estimated_chars,
                        compression_ratio=1.0,
                        retained_evidence_ids=[item.evidence_id for item in shadow_context.items],
                        omitted_evidence_ids=shadow_context.omitted_evidence_ids,
                        required_evidence_ids=[item.evidence_id for item in shadow_context.items if item.required],
                        required_evidence_retention=1.0,
                        strategies=[], fallback=True, fallback_reason=str(exc),
                    )
                    await self._emit(request, StepEvent(
                        step_key="context.compression", agent_name="context_builder", step_type="CONTEXT_COMPRESS",
                        status=RunStatus.PARTIAL, summary="compression failed; using raw Evidence fallback",
                        output=compression_report.model_dump(mode="json"),
                    ))
                    metrics.inc("agent_context_compression_fallback", "error")
                    metrics.observe("context_compression_ratio", compression_report.compression_ratio, "fallback")
                return state.model_copy(update={"evidence": evidence, "evidence_ids": [item.evidence_id for item in evidence],
                    "evidence_ledger_version": ledger.version, "conflicts": conflicts, "missing_required_evidence": missing,
                    "shadow_context": shadow_context, "compressed_context": compressed_context,
                    "compression_report": compression_report})
            if stage == "DIAGNOSE":
                partial = [item.agent for item in state.results if item.status != RunStatus.SUCCEEDED]
                diagnosis_evidence = state.evidence
                if self.context_compression_enabled and state.compressed_context is not None:
                    diagnosis_evidence = context_items_to_evidence(state.compressed_context)
                async with self._provider_semaphore:
                    diagnosis = await self.reasoner.diagnose(request.incident, diagnosis_evidence, partial, request)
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
            metrics.observe("stage_duration_ms", (time.monotonic() - stage_started) * 1000, stage)
            self._sinks.pop(key, None)

    async def _emit(self, request: StartRunRequest, event: StepEvent) -> None:
        """把阶段事件发给该 Run 的 CallbackSink，供 Core 记录步骤与 Trace。"""
        await self._sinks[str(request.run_id)].emit(event)

    async def _specialist(
        self,
        request: StartRunRequest,
        call: ToolCall,
        context: InvocationContext,
        *,
        cancel_event: asyncio.Event | None = None,
    ) -> InvestigationResult:
        """调用治理工具并让 Reasoner 分析证据，产出单个 Specialist 的调查结果。"""
        async def record_harness_event(event: HarnessEvent) -> None:
            """把 Harness 调用轨迹转成 Core 步骤事件，便于审计每次工具调用。"""
            await self._emit_harness_event(request, event)

        try:
            invocation = await self.harness.invoke(
                call,
                context,
                cancel_event=cancel_event,
                after_tool_call=record_harness_event,
            )
            async with self._provider_semaphore:
                analysis = await self.reasoner.analyze(call.agent_name, request.incident, invocation.evidence, request)
            result = InvestigationResult(
                agent=call.agent_name, summary=analysis.summary, confidence=analysis.confidence,
                evidence=invocation.evidence,
                remaining_questions=analysis.remaining_questions or ([] if invocation.evidence else [f"{call.tool_name} returned no evidence"]),
            )
        except HarnessError as exc:
            # 取消是编排控制信号，不能被降级成一个普通 Specialist partial。
            if exc.error_class == HarnessErrorClass.CANCELLED:
                raise
            result = InvestigationResult(
                agent=call.agent_name, status=RunStatus.PARTIAL, summary=f"{call.tool_name} failed",
                confidence=0, remaining_questions=[str(exc)],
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

    async def _emit_harness_event(self, request: StartRunRequest, event: HarnessEvent) -> None:
        """把 Harness 的低基数事件接入现有 Core Step/Trace 回调。"""
        if event.status == "SUCCEEDED":
            status = RunStatus.SUCCEEDED
        elif event.error_class == HarnessErrorClass.CANCELLED:
            status = RunStatus.CANCELLED
        elif event.error_class == HarnessErrorClass.TIMEOUT:
            status = RunStatus.TIMED_OUT
        else:
            status = RunStatus.PARTIAL
        detail = event.error_code or event.status.lower()
        await self._emit(request, StepEvent(
            step_key=f"harness.{event.invocation_key}.{event.attempt}",
            agent_name=event.agent_name,
            step_type="TOOL_HARNESS",
            status=status,
            summary=f"{event.tool_name} {detail}",
            output=event.model_dump(mode="json"),
        ))
