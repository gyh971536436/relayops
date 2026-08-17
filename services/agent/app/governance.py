"""工具治理：Allow-list、Deadline、预算和调用上下文。"""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Protocol
from uuid import UUID

from jsonschema import ValidationError, validate
from pydantic import BaseModel, Field

from .models import Evidence, IncidentContext


class ToolSpec(BaseModel):
    name: str
    version: str = "1.0.0"
    description: str
    input_schema: dict[str, Any]
    output_schema: dict[str, Any] = Field(default_factory=lambda: {"type": "array"})
    risk_level: str = "L0"
    read_only: bool = True
    required_permission: str = "observability:read"
    timeout_seconds: float = Field(default=4, gt=0, le=30)
    max_output_bytes: int = Field(default=32_768, ge=256, le=1_048_576)
    retry_policy: str = "none"
    idempotency_strategy: str = "arguments_sha256"


class ToolCall(BaseModel):
    tool_name: str
    arguments: dict[str, Any]
    agent_name: str
    # 动态调查跨轮次去重；不参与业务参数校验，供 Harness/审计追踪。
    dedupe_key: str | None = None


class ToolInvocationResult(BaseModel):
    invocation_key: str
    status: str
    evidence: list[Evidence] = Field(default_factory=list)
    error_code: str | None = None
    latency_ms: int
    truncated: bool = False


class ToolPolicyError(RuntimeError):
    def __init__(self, code: str, message: str) -> None:
        """记录稳定的策略错误码，供 Harness 映射重试与权限分类。"""
        super().__init__(message)
        self.code = code


class AuditSink(Protocol):
    async def __call__(self, payload: dict[str, Any]) -> None:
        """把工具调用审计写入 Core，支撑可追溯的 invocation 记录。"""
        ...


@dataclass
class InvocationContext:
    run_id: UUID
    task_id: UUID | None
    skill_id: str
    skill_version: str
    allowed_tools: frozenset[str]
    deadline_at: datetime
    max_tool_calls: int
    token_budget: int
    service_name: str
    environment: str
    trace_id: str
    stage: str = "INVESTIGATE"
    permission: str = "observability:read"
    calls_used: int = 0
    tokens_used: int = 0
    sequence_by_tool: dict[str, int] = field(default_factory=dict)

    def reserve(self, tool_name: str) -> int:
        """占用一次工具调用配额并返回该工具的序号，用于生成幂等 invocation_key。"""
        if self.calls_used >= self.max_tool_calls:
            raise ToolPolicyError("TOOL_BUDGET_EXHAUSTED", "tool call budget exhausted")
        self.calls_used += 1
        sequence = self.sequence_by_tool.get(tool_name, 0) + 1
        self.sequence_by_tool[tool_name] = sequence
        return sequence

    def reserve_tokens(self, estimated: int) -> None:
        """占用估算 Token 预算，防止单次调查把模型上下文打满。"""
        if self.tokens_used + estimated > self.token_budget:
            raise ToolPolicyError("TOKEN_BUDGET_EXHAUSTED", "token budget exhausted")
        self.tokens_used += estimated


Handler = Callable[[dict[str, Any]], Awaitable[list[Evidence]]]


class GovernedTools:
    def __init__(self, audit_sink: AuditSink | None = None) -> None:
        """初始化只读工具注册表，可选把审计发送到 Core。"""
        self.specs: dict[str, ToolSpec] = {}
        self.handlers: dict[str, Handler] = {}
        self.audit_sink = audit_sink

    def register(self, spec: ToolSpec, handler: Handler) -> None:
        """注册只读工具；写工具会被拒绝，保证调查阶段无法直接改系统。"""
        if spec.name in self.specs:
            raise ValueError(f"duplicate tool: {spec.name}")
        if not spec.read_only:
            raise ValueError("agent registry accepts read-only tools only")
        self.specs[spec.name] = spec
        self.handlers[spec.name] = handler

    def discover(self) -> list[ToolSpec]:
        """返回已注册工具规格，供 MCP 适配器和 Planner 发现 Allow-list。"""
        return [self.specs[name] for name in sorted(self.specs)]

    async def invoke(self, call: ToolCall, context: InvocationContext) -> ToolInvocationResult:
        """在 Allow-list、权限、范围、Deadline 和预算约束下执行一次只读工具调用。"""
        started = datetime.now(timezone.utc)
        start_clock = time.monotonic()
        spec = self.specs.get(call.tool_name)
        sequence = context.sequence_by_tool.get(call.tool_name, 0) + 1
        invocation_key = self._key(context, call, sequence)
        arguments = _redact(call.arguments)
        arguments_json = _canonical(arguments)
        arguments_hash = hashlib.sha256(arguments_json).hexdigest()
        base = {
            "run_id": str(context.run_id), "task_id": str(context.task_id) if context.task_id else None,
            "trace_id": context.trace_id,
            "invocation_key": invocation_key, "skill_id": context.skill_id, "skill_version": context.skill_version,
            "agent_name": call.agent_name, "tool_name": call.tool_name,
            "tool_version": spec.version if spec else "unknown", "arguments": arguments,
            "arguments_sha256": arguments_hash, "risk_level": spec.risk_level if spec else "L0",
            "started_at": started.isoformat(),
        }
        try:
            if spec is None:
                raise ToolPolicyError("TOOL_NOT_REGISTERED", f"unregistered tool: {call.tool_name}")
            if call.tool_name not in context.allowed_tools:
                raise ToolPolicyError("TOOL_NOT_ALLOWED", f"tool not allowed by skill: {call.tool_name}")
            if spec.required_permission != context.permission:
                raise ToolPolicyError("PERMISSION_DENIED", "required permission is missing")
            if datetime.now(timezone.utc) >= context.deadline_at:
                raise ToolPolicyError("DEADLINE_EXCEEDED", "run deadline exceeded")
            try:
                validate(call.arguments, spec.input_schema)
            except ValidationError as exc:
                raise ToolPolicyError("INVALID_ARGUMENTS", exc.message) from exc
            incident = call.arguments.get("incident", {})
            if incident.get("service_name") != context.service_name or incident.get("environment") != context.environment:
                raise ToolPolicyError("SCOPE_DENIED", "tool arguments exceed incident service/environment scope")
            context.reserve(call.tool_name)
            context.reserve_tokens(max(1, len(_canonical(call.arguments)) // 4))
            remaining = (context.deadline_at - datetime.now(timezone.utc)).total_seconds()
            async with asyncio.timeout(min(spec.timeout_seconds, remaining)):
                evidence = await self.handlers[call.tool_name](call.arguments)
            evidence, truncated = _limit_evidence(evidence, spec.max_output_bytes)
            latency = int((time.monotonic() - start_clock) * 1000)
            result = ToolInvocationResult(invocation_key=invocation_key, status="SUCCEEDED", evidence=evidence, latency_ms=latency, truncated=truncated)
            await self._audit(base | {"policy_decision": "ALLOWED", "status": result.status,
                "result_summary": {"evidence_ids": [item.evidence_id for item in evidence], "truncated": truncated},
                "latency_ms": latency, "finished_at": datetime.now(timezone.utc).isoformat()})
            return result
        except ToolPolicyError as exc:
            latency = int((time.monotonic() - start_clock) * 1000)
            await self._audit(base | {"policy_decision": "DENIED", "status": "DENIED", "error_code": exc.code,
                "result_summary": {}, "latency_ms": latency, "finished_at": datetime.now(timezone.utc).isoformat()})
            raise
        except TimeoutError as exc:
            latency = int((time.monotonic() - start_clock) * 1000)
            await self._audit(base | {"policy_decision": "ALLOWED", "status": "TIMED_OUT", "error_code": "TOOL_TIMEOUT",
                "result_summary": {}, "latency_ms": latency, "finished_at": datetime.now(timezone.utc).isoformat()})
            raise ToolPolicyError("TOOL_TIMEOUT", "tool timed out") from exc
        except Exception as exc:
            latency = int((time.monotonic() - start_clock) * 1000)
            await self._audit(base | {"policy_decision": "ALLOWED", "status": "FAILED", "error_code": type(exc).__name__,
                "result_summary": {}, "latency_ms": latency, "finished_at": datetime.now(timezone.utc).isoformat()})
            raise

    async def _audit(self, payload: dict[str, Any]) -> None:
        """仅在存在持久化 task_id 时上报审计，避免演示 Run 污染 Core。"""
        if self.audit_sink is not None and payload.get("task_id"):
            await self.audit_sink(payload)

    @staticmethod
    def _key(context: InvocationContext, call: ToolCall, sequence: int) -> str:
        """用 Run/Task/Skill/工具序号生成可重复 invocation_key，不写入原始参数。"""
        raw = f"{context.run_id}:{context.task_id}:{context.skill_id}:{context.stage}:{call.agent_name}:{call.tool_name}:{sequence}"
        return hashlib.sha256(raw.encode()).hexdigest()


class DeterministicPlanner:
    def plan(self, tools: list[str], incident: IncidentContext) -> list[ToolCall]:
        """按 Skill Allow-list 生成确定性工具调用，不让模型自行挑选写工具。"""
        calls = []
        agents = {
            "query_metrics": "metrics",
            "query_logs": "logs",
            "query_deployments": "deploy",
            "query_topology": "topology",
            "search_runbooks": "runbook",
        }
        for tool in tools:
            arguments: dict[str, Any] = {"incident": incident.model_dump(mode="json")}
            if tool == "search_runbooks":
                arguments["query"] = f"{incident.service_name} {incident.title} rollback dependency database"
            calls.append(ToolCall(tool_name=tool, agent_name=agents.get(tool, tool), arguments=arguments))
        return calls


class ModelPlanner:
    def validate_calls(self, raw_calls: list[dict[str, Any]], catalog: set[str]) -> list[ToolCall]:
        """校验模型规划的工具必须落在注册表内，防止越权调用。"""
        calls = [ToolCall.model_validate(item) for item in raw_calls]
        if any(call.tool_name not in catalog for call in calls):
            raise ToolPolicyError("TOOL_NOT_REGISTERED", "model selected a tool outside the catalog")
        return calls


def _canonical(value: Any) -> bytes:
    """把参数序列化为稳定 JSON，用于哈希、体积限制和 Token 估算。"""
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def _redact(value: Any) -> Any:
    """递归脱敏密钥类字段，避免审计日志泄露 Token 或密码。"""
    secret = re.compile(r"token|secret|password|authorization|api[_-]?key", re.I)
    if isinstance(value, dict):
        return {key: "[REDACTED]" if secret.search(str(key)) else _redact(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_redact(item) for item in value]
    return value


def _limit_evidence(items: list[Evidence], limit: int) -> tuple[list[Evidence], bool]:
    """按输出字节上限截断证据内容，防止工具结果撑爆后续 Context。"""
    sanitized = [item.model_copy(update={"content": _sanitize_text(item.content), "attributes": _redact(item.attributes)}) for item in items]
    if len(_canonical([item.model_dump(mode="json") for item in sanitized])) <= limit:
        return sanitized, False
    available = max(64, limit // max(1, len(items)) - 512)
    trimmed = [item.model_copy(update={"content": _sanitize_text(item.content).encode()[:available].decode(errors="ignore"),
        "attributes": _redact(item.attributes) | {"truncated": True}}) for item in items]
    return trimmed, True


def _sanitize_text(value: str) -> str:
    """从证据正文中抹掉内嵌密钥，避免日志/指标内容把密钥带进诊断。"""
    return re.sub(r"(?i)(token|secret|password|api[_-]?key)\s*[:=]\s*[^\s,;]+", r"\1=[REDACTED]", value)
