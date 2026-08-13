"""阶段 4 Harness 的安全、重试、取消和结果契约测试。"""

from datetime import timedelta
from uuid import uuid4

import pytest

from app.governance import GovernedTools, InvocationContext, ToolCall, ToolSpec
from app.harness import (
    AgentHarness,
    HarnessError,
    HarnessErrorClass,
    HarnessPolicy,
    TemporaryToolError,
)
from app.models import Evidence, utcnow


def make_context(*, allowed=frozenset({"query_metrics"}), max_calls=3, tokens=1000, seconds=10):
    return InvocationContext(
        run_id=uuid4(), task_id=uuid4(), skill_id="test", skill_version="1",
        allowed_tools=allowed, deadline_at=utcnow() + timedelta(seconds=seconds),
        max_tool_calls=max_calls, token_budget=tokens, service_name="orders",
        environment="staging", trace_id="0" * 32,
    )


def make_call(name="query_metrics"):
    return ToolCall(
        tool_name=name,
        agent_name="metrics",
        arguments={"incident": {"service_name": "orders", "environment": "staging"}},
    )


def make_tools(handler):
    tools = GovernedTools()
    tools.register(
        ToolSpec(
            name="query_metrics", description="metrics",
            input_schema={"type": "object", "required": ["incident"], "properties": {"incident": {"type": "object"}}},
        ),
        handler,
    )
    return tools


async def test_temporary_error_retries_once_and_records_bounded_trace():
    attempts = 0
    events = []

    async def handler(_):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise TemporaryToolError("observability dependency unavailable")
        return [Evidence(evidence_id="metric-1", source_type="METRIC", source="fixture", title="ok", content="healthy")]

    result = await AgentHarness(make_tools(handler), HarnessPolicy(max_attempts=2)).invoke(
        make_call(), make_context(), after_tool_call=events.append,
    )

    assert result.status == "SUCCEEDED"
    assert attempts == 2
    assert [event.status for event in events] == ["RETRYING", "SUCCEEDED"]
    assert events[0].error_class == HarnessErrorClass.TEMPORARY
    assert events[0].retryable is True
    assert events[-1].calls_after == 2
    assert len(events[-1].span_id) == 16
    assert len(events[-1].parent_span_id) == 16
    assert len(events[-1].input_sha256) == 64
    assert len(events[-1].output_sha256 or "") == 64


async def test_permission_error_is_not_retried():
    called = 0
    events = []

    async def handler(_):
        nonlocal called
        called += 1
        return []

    with pytest.raises(Exception) as error:
        await AgentHarness(make_tools(handler)).invoke(
            make_call(), make_context(allowed=frozenset()), after_tool_call=events.append,
        )

    assert getattr(error.value, "code") == "TOOL_NOT_ALLOWED"
    assert called == 0
    assert len(events) == 1
    assert events[0].error_class == HarnessErrorClass.PERMISSION
    assert events[0].retryable is False


@pytest.mark.parametrize("kind", ["cancel", "deadline", "budget"])
async def test_no_new_call_when_cancelled_deadline_or_budget_exhausted(kind):
    called = 0

    async def handler(_):
        nonlocal called
        called += 1
        return []

    cancel_event = None
    if kind == "cancel":
        cancel_event = __import__("asyncio").Event()
        cancel_event.set()
    context = make_context(
        seconds=-1 if kind == "deadline" else 10,
        max_calls=0 if kind == "budget" else 3,
    )
    with pytest.raises(HarnessError) as error:
        await AgentHarness(make_tools(handler)).invoke(make_call(), context, cancel_event=cancel_event)

    assert called == 0
    expected = {
        "cancel": HarnessErrorClass.CANCELLED,
        "deadline": HarnessErrorClass.TIMEOUT,
        "budget": HarnessErrorClass.BUDGET,
    }[kind]
    assert error.value.error_class == expected


async def test_duplicate_evidence_is_schema_failure_and_not_retried():
    calls = 0

    async def handler(_):
        nonlocal calls
        calls += 1
        item = Evidence(evidence_id="same", source_type="LOG", source="fixture", title="x", content="x")
        return [item, item]

    with pytest.raises(HarnessError) as error:
        await AgentHarness(make_tools(handler)).invoke(make_call(), make_context())

    assert error.value.error_class == HarnessErrorClass.SCHEMA
    assert calls == 1
