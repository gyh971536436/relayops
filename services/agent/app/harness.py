"""Agent Harness：统一治理每一次 Specialist 工具调用的生命周期。

Harness 不拥有写权限，也不替换 ``GovernedTools``。它位于 Specialist 与
GovernedTools 之间，负责把取消、父级 deadline、有限重试、结果契约校验和
脱敏后的调用轨迹收敛到一个可测试的边界。
"""

from __future__ import annotations

import asyncio
import inspect
import time
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Awaitable, Callable

from pydantic import BaseModel, Field, ValidationError

from .governance import (
    GovernedTools,
    InvocationContext,
    ToolCall,
    ToolInvocationResult,
    ToolPolicyError,
)
from .telemetry import metrics, stable_hash
from .resilience import BulkheadFull, CircuitOpen, ResilientToolExecutor


class HarnessErrorClass(StrEnum):
    """调用错误的稳定分类；业务层不应依赖 Python 异常类名。"""

    TEMPORARY = "TEMPORARY"
    PERMISSION = "PERMISSION"
    VALIDATION = "VALIDATION"
    CONFLICT = "CONFLICT"
    TIMEOUT = "TIMEOUT"
    CANCELLED = "CANCELLED"
    BUDGET = "BUDGET"
    SCHEMA = "SCHEMA"
    UNKNOWN = "UNKNOWN"


class HarnessError(RuntimeError):
    """Harness 产生的可判定错误。"""

    def __init__(self, code: str, message: str, error_class: HarnessErrorClass) -> None:
        """携带稳定错误码与分类，让调查图按类型决定重试、弃权或取消。"""
        super().__init__(message)
        self.code = code
        self.error_class = error_class


class TemporaryToolError(RuntimeError):
    """工具依赖短暂不可用，可被 Harness 有限重试。"""


class ConflictToolError(RuntimeError):
    """工具返回与当前调查范围冲突的数据，不应盲目重试。"""


@dataclass(frozen=True)
class HarnessPolicy:
    """Harness 的进程级策略；工具本身仍受 GovernedTools 的安全约束。"""

    max_attempts: int = 2
    retry_backoff_seconds: float = 0.0

    def __post_init__(self) -> None:
        """校验重试次数与退避时间为非负，避免错误配置导致无限调用。"""
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be positive")
        if self.retry_backoff_seconds < 0:
            raise ValueError("retry_backoff_seconds cannot be negative")


@dataclass(frozen=True)
class HarnessCallContext:
    """before hook 可以读取的最小调用上下文，不包含原始敏感参数。"""

    call: ToolCall
    invocation_key: str
    attempt: int
    trace_id: str
    calls_used: int
    token_usage: int


class HarnessEvent(BaseModel):
    """可发送到 Trace 的低基数调用事件；不保存 arguments 或完整结果。"""

    invocation_key: str
    trace_id: str
    agent_name: str
    stage: str = "INVESTIGATE"
    skill_id: str
    tool_name: str
    attempt: int = Field(ge=1)
    status: str
    error_class: HarnessErrorClass | None = None
    error_code: str | None = None
    duration_ms: int = Field(ge=0)
    calls_before: int = Field(ge=0)
    calls_after: int = Field(ge=0)
    tokens_before: int = Field(ge=0)
    tokens_after: int = Field(ge=0)
    evidence_count: int = Field(default=0, ge=0)
    truncated: bool = False
    retryable: bool = False
    span_id: str
    parent_span_id: str
    input_sha256: str
    output_sha256: str | None = None


BeforeHook = Callable[[HarnessCallContext], Awaitable[None] | None]
AfterHook = Callable[[HarnessEvent], Awaitable[None] | None]


class AgentHarness:
    """所有 Specialist 的只读工具调用入口。"""

    def __init__(self, tools: GovernedTools, policy: HarnessPolicy | None = None, *, resilience: ResilientToolExecutor | None = None) -> None:
        """把治理工具与弹性执行器组成 Specialist 的统一只读调用入口。"""
        self.tools = tools
        self.policy = policy or HarnessPolicy()
        self.resilience = resilience or ResilientToolExecutor()

    async def invoke(
        self,
        call: ToolCall,
        context: InvocationContext,
        *,
        cancel_event: asyncio.Event | None = None,
        stage: str = "INVESTIGATE",
        before_tool_call: BeforeHook | None = None,
        after_tool_call: AfterHook | None = None,
    ) -> ToolInvocationResult:
        """执行一次带治理的调用；仅临时错误可以消耗有限重试次数。"""
        last_error: BaseException | None = None
        for attempt in range(1, self.policy.max_attempts + 1):
            started = time.monotonic()
            calls_before, tokens_before = context.calls_used, context.tokens_used
            invocation_key = self._governed_key(
                context, call, context.sequence_by_tool.get(call.tool_name, 0) + 1
            )
            try:
                self._check_before_call(context, cancel_event)
            except asyncio.CancelledError:
                event = self._event(
                    call, context, stage, attempt, "CANCELLED", started,
                    calls_before, tokens_before, error_class=HarnessErrorClass.CANCELLED,
                    error_code="TASK_CANCELLED",
                )
                await self._record(event, after_tool_call)
                raise
            except BaseException as exc:
                error_class, error_code = classify_error(exc)
                event = self._event(
                    call, context, stage, attempt, "FAILED", started,
                    calls_before, tokens_before, error_class=error_class, error_code=error_code,
                )
                await self._record(event, after_tool_call)
                raise
            hook_context = HarnessCallContext(
                call=call,
                invocation_key=invocation_key,
                attempt=attempt,
                trace_id=context.trace_id,
                calls_used=calls_before,
                token_usage=tokens_before,
            )
            if before_tool_call is not None:
                await _maybe_await(before_tool_call(hook_context))
            try:
                result = await self.resilience.execute(
                    tool_name=call.tool_name,
                    cache_key=stable_hash({"tool": call.tool_name, "arguments": call.arguments}),
                    invocation_key=invocation_key,
                    operation=lambda: self.tools.invoke(call, context),
                )
                result = self._validate_result(result)
                if cancel_event is not None and cancel_event.is_set():
                    raise HarnessError("RUN_CANCELLED", "run cancelled after tool completed", HarnessErrorClass.CANCELLED)
                event = self._event(
                    call, context, stage, attempt, result.status, started,
                    calls_before, tokens_before, evidence_count=len(result.evidence),
                    truncated=result.truncated,
                    output_sha256=stable_hash({"status": result.status, "evidence_ids": [item.evidence_id for item in result.evidence]}),
                )
                await self._record(event, after_tool_call)
                return result
            except asyncio.CancelledError:
                event = self._event(
                    call, context, stage, attempt, "CANCELLED", started,
                    calls_before, tokens_before, error_class=HarnessErrorClass.CANCELLED,
                    error_code="TASK_CANCELLED",
                )
                await self._record(event, after_tool_call)
                raise
            except BaseException as exc:
                error_class, error_code = classify_error(exc)
                retryable = error_class == HarnessErrorClass.TEMPORARY
                last_error = exc
                event = self._event(
                    call, context, stage, attempt, "RETRYING" if retryable and attempt < self.policy.max_attempts else "FAILED",
                    started, calls_before, tokens_before, error_class=error_class, error_code=error_code,
                    retryable=retryable and attempt < self.policy.max_attempts,
                )
                await self._record(event, after_tool_call)
                if not retryable or attempt >= self.policy.max_attempts:
                    raise
                self._check_before_call(context, cancel_event)
                if self.policy.retry_backoff_seconds:
                    await self._sleep_with_deadline(self.policy.retry_backoff_seconds, context, cancel_event)
        assert last_error is not None
        raise last_error

    @staticmethod
    def _check_before_call(context: InvocationContext, cancel_event: asyncio.Event | None) -> None:
        """在真正调用前检查取消、父级 Deadline 和预算，避免无效下游请求。"""
        if cancel_event is not None and cancel_event.is_set():
            raise HarnessError("RUN_CANCELLED", "run cancelled before tool call", HarnessErrorClass.CANCELLED)
        if context.deadline_at.timestamp() <= time.time():
            raise HarnessError("DEADLINE_EXCEEDED", "parent deadline exceeded", HarnessErrorClass.TIMEOUT)
        if context.calls_used >= context.max_tool_calls:
            raise HarnessError("TOOL_BUDGET_EXHAUSTED", "tool call budget exhausted", HarnessErrorClass.BUDGET)
        if context.tokens_used >= context.token_budget:
            raise HarnessError("TOKEN_BUDGET_EXHAUSTED", "token budget exhausted", HarnessErrorClass.BUDGET)

    @staticmethod
    async def _sleep_with_deadline(seconds: float, context: InvocationContext, cancel_event: asyncio.Event | None) -> None:
        """在 Deadline 与取消信号约束下等待重试退避，超时或取消则立即失败。"""
        remaining = max(0.0, (context.deadline_at.timestamp() - time.time()))
        if remaining <= 0:
            raise HarnessError("DEADLINE_EXCEEDED", "parent deadline exceeded", HarnessErrorClass.TIMEOUT)
        if cancel_event is None:
            await asyncio.sleep(min(seconds, remaining))
            return
        try:
            await asyncio.wait_for(cancel_event.wait(), timeout=min(seconds, remaining))
        except asyncio.TimeoutError:
            return
        raise HarnessError("RUN_CANCELLED", "run cancelled during retry backoff", HarnessErrorClass.CANCELLED)

    @staticmethod
    def _validate_result(result: Any) -> ToolInvocationResult:
        """校验工具结果符合 Evidence 契约，拒绝重复或空的 evidence_id。"""
        try:
            validated = result if isinstance(result, ToolInvocationResult) else ToolInvocationResult.model_validate(result)
        except (ValidationError, TypeError, ValueError) as exc:
            raise HarnessError("RESULT_SCHEMA_INVALID", "tool result violates ToolInvocationResult schema", HarnessErrorClass.SCHEMA) from exc
        evidence_ids = [item.evidence_id for item in validated.evidence]
        if any(not item for item in evidence_ids) or len(evidence_ids) != len(set(evidence_ids)):
            raise HarnessError("RESULT_SCHEMA_INVALID", "tool result contains invalid or duplicate evidence ids", HarnessErrorClass.SCHEMA)
        return validated

    @staticmethod
    def _event(
        call: ToolCall,
        context: InvocationContext,
        stage: str,
        attempt: int,
        status: str,
        started: float,
        calls_before: int,
        tokens_before: int,
        *,
        error_class: HarnessErrorClass | None = None,
        error_code: str | None = None,
        evidence_count: int = 0,
        truncated: bool = False,
        retryable: bool = False,
        output_sha256: str | None = None,
    ) -> HarnessEvent:
        """构造低基数 Harness 事件，只保存哈希与计数，不写入原始参数。"""
        sequence = context.sequence_by_tool.get(call.tool_name, 0) or 1
        invocation_key = AgentHarness._key_from_context(context, call, sequence)
        parent_span_id = stable_hash({"trace_id": context.trace_id, "stage": stage})[:16]
        return HarnessEvent(
            invocation_key=invocation_key,
            trace_id=context.trace_id, agent_name=call.agent_name, stage=stage,
            skill_id=context.skill_id, tool_name=call.tool_name, attempt=attempt,
            status=status, error_class=error_class, error_code=error_code,
            duration_ms=max(0, int((time.monotonic() - started) * 1000)),
            calls_before=calls_before, calls_after=context.calls_used,
            tokens_before=tokens_before, tokens_after=context.tokens_used,
            evidence_count=evidence_count, truncated=truncated, retryable=retryable,
            span_id=invocation_key[:16], parent_span_id=parent_span_id,
            input_sha256=stable_hash(call.arguments), output_sha256=output_sha256,
        )

    @staticmethod
    def _key_from_context(context: InvocationContext, call: ToolCall, sequence: int) -> str:
        """按当前序号生成与 GovernedTools 对齐的 invocation_key。"""
        return AgentHarness._governed_key(context, call, sequence)

    @staticmethod
    def _governed_key(context: InvocationContext, call: ToolCall, sequence: int) -> str:
        """复现 GovernedTools 的键算法，让 Harness Trace 能与 Core 审计对齐。"""
        # 只通过公开行为生成与 GovernedTools 相同的可重复键；避免把原始参数写入 Trace。
        import hashlib
        raw = f"{context.run_id}:{context.task_id}:{context.skill_id}:{context.stage}:{call.agent_name}:{call.tool_name}:{sequence}"
        return hashlib.sha256(raw.encode()).hexdigest()

    async def _record(self, event: HarnessEvent, after_tool_call: AfterHook | None) -> None:
        """写入低基数指标并触发 after hook，把调用轨迹接到调查图回调。"""
        metrics.inc("harness_tool_call", event.status)
        metrics.observe("tool_duration_ms", event.duration_ms, event.tool_name)
        metrics.observe("tool_calls_used", event.calls_after, event.stage)
        metrics.observe("tool_tokens_used", event.tokens_after, event.stage)
        if event.error_class is not None:
            metrics.inc("harness_tool_error", event.error_class.value)
            if event.error_class == HarnessErrorClass.BUDGET:
                metrics.inc("agent_budget_exceeded", event.error_code or "unknown")
        if after_tool_call is not None:
            await _maybe_await(after_tool_call(event))


def classify_error(exc: BaseException) -> tuple[HarnessErrorClass, str]:
    """把底层异常映射到稳定的重试矩阵。"""
    if isinstance(exc, HarnessError):
        return exc.error_class, exc.code
    if isinstance(exc, ToolPolicyError):
        code = exc.code
        if code in {"TOOL_NOT_REGISTERED", "TOOL_NOT_ALLOWED", "PERMISSION_DENIED", "SCOPE_DENIED"}:
            return HarnessErrorClass.PERMISSION, code
        if code in {"INVALID_ARGUMENTS"}:
            return HarnessErrorClass.VALIDATION, code
        if code in {"TOOL_BUDGET_EXHAUSTED", "TOKEN_BUDGET_EXHAUSTED"}:
            return HarnessErrorClass.BUDGET, code
        if code in {"DEADLINE_EXCEEDED", "TOOL_TIMEOUT"}:
            return HarnessErrorClass.TIMEOUT, code
        return HarnessErrorClass.UNKNOWN, code
    if isinstance(exc, ConflictToolError):
        return HarnessErrorClass.CONFLICT, type(exc).__name__
    if isinstance(exc, (TemporaryToolError, BulkheadFull, CircuitOpen)) or isinstance(exc, (ConnectionError, OSError)):
        return HarnessErrorClass.TEMPORARY, type(exc).__name__
    if isinstance(exc, (TimeoutError, asyncio.TimeoutError)):
        return HarnessErrorClass.TIMEOUT, type(exc).__name__
    return HarnessErrorClass.UNKNOWN, type(exc).__name__


async def _maybe_await(value: Awaitable[None] | None) -> None:
    """兼容同步/异步 Hook，避免 before/after 回调阻塞 Harness 生命周期。"""
    if inspect.isawaitable(value):
        await value
