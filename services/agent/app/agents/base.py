"""统一 Specialist 子图基类：结构化输入、治理工具和部分失败输出。"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

from ..governance import InvocationContext, ToolCall
from ..harness import AgentHarness, HarnessError, HarnessErrorClass, HarnessEvent
from ..models import RunStatus, SpecialistRequest, SpecialistResult, StartRunRequest
from ..reasoner import Reasoner
from ..telemetry import stable_hash


AfterToolCall = Callable[[HarnessEvent], Awaitable[None]]


def specialist_call_key(
    request: SpecialistRequest,
    *,
    specialist: str,
    tool_name: str,
) -> str:
    """生成跨轮次稳定去重键，不把原始上下文写入事件或日志。"""
    return stable_hash({
        "run_id": str(request.run_id),
        "specialist": specialist,
        "tool_name": tool_name,
        "incident": request.incident.model_dump(mode="json"),
        "window_start": request.window_start.isoformat() if request.window_start else None,
        "window_end": request.window_end.isoformat() if request.window_end else None,
    })


@dataclass(frozen=True)
class SpecialistSpec:
    """一个专家子图的公开能力边界。"""

    name: str
    tool_name: str
    evidence_type: str
    agent_version: str = "v1"
    reasoner_name: str | None = None
    query_suffix: str = ""


class ReadOnlySpecialist:
    """每个 Specialist 只拿到一个结构化 Request 和一个只读工具。"""

    def __init__(self, spec: SpecialistSpec) -> None:
        self.spec = spec

    async def run(
        self,
        request: SpecialistRequest,
        *,
        root_request: StartRunRequest,
        harness: AgentHarness,
        context: InvocationContext,
        reasoner: Reasoner,
        cancel_event: Any = None,
        after_tool_call: AfterToolCall | None = None,
    ) -> SpecialistResult:
        """执行一次受限工具调用；失败转为 Partial，不影响其他专家。"""
        started = time.monotonic()
        if self.spec.tool_name not in request.allowed_tools:
            return SpecialistResult(
                agent_name=self.spec.name,
                agent_version=self.spec.agent_version,
                status=RunStatus.PARTIAL,
                summary="specialist tool is outside its scoped allow-list",
                missing_evidence=[self.spec.evidence_type],
                error_class=HarnessErrorClass.PERMISSION.value,
                error_code="SPECIALIST_TOOL_NOT_ALLOWED",
                latency_ms=int((time.monotonic() - started) * 1000),
            )
        if request.tool_budget < 1 or context.calls_used >= context.max_tool_calls or context.tokens_used >= request.token_budget:
            return SpecialistResult(
                agent_name=self.spec.name,
                agent_version=self.spec.agent_version,
                status=RunStatus.PARTIAL,
                summary="specialist budget exhausted before tool call",
                missing_evidence=[self.spec.evidence_type],
                error_class=HarnessErrorClass.BUDGET.value,
                error_code="SPECIALIST_BUDGET_EXHAUSTED",
                latency_ms=int((time.monotonic() - started) * 1000),
            )
        arguments: dict[str, Any] = {"incident": request.incident.model_dump(mode="json")}
        if self.spec.query_suffix:
            arguments["query"] = f"{request.incident.service_name} {request.incident.title} {self.spec.query_suffix}".strip()
        call = ToolCall(
            tool_name=self.spec.tool_name,
            agent_name=self.spec.name,
            arguments=arguments,
            dedupe_key=specialist_call_key(request, specialist=self.spec.name, tool_name=self.spec.tool_name),
        )
        try:
            invocation = await harness.invoke(
                call,
                context,
                cancel_event=cancel_event,
                after_tool_call=after_tool_call,
            )
            analysis = await reasoner.analyze(
                self.spec.reasoner_name or self.spec.name,
                request.incident,
                invocation.evidence,
                root_request,
            )
            return SpecialistResult(
                agent_name=self.spec.name,
                agent_version=self.spec.agent_version,
                status=RunStatus.SUCCEEDED,
                summary=analysis.summary,
                evidence=invocation.evidence,
                missing_evidence=[] if invocation.evidence else [self.spec.evidence_type],
                tool_invocation_ids=[invocation.invocation_key],
                tool_calls_used=1,
                token_usage=context.tokens_used,
                latency_ms=int((time.monotonic() - started) * 1000),
            )
        except HarnessError as exc:
            if exc.error_class == HarnessErrorClass.CANCELLED:
                raise
            return SpecialistResult(
                agent_name=self.spec.name,
                agent_version=self.spec.agent_version,
                status=RunStatus.PARTIAL,
                summary=f"{self.spec.tool_name} failed",
                missing_evidence=[self.spec.evidence_type],
                error_class=exc.error_class.value,
                error_code=exc.code,
                latency_ms=int((time.monotonic() - started) * 1000),
            )
        except Exception as exc:
            return SpecialistResult(
                agent_name=self.spec.name,
                agent_version=self.spec.agent_version,
                status=RunStatus.PARTIAL,
                summary=f"{self.spec.tool_name} failed",
                missing_evidence=[self.spec.evidence_type],
                error_class=HarnessErrorClass.UNKNOWN.value,
                error_code=type(exc).__name__,
                latency_ms=int((time.monotonic() - started) * 1000),
            )
