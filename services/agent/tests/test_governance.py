from datetime import timedelta
from uuid import uuid4

import pytest

from app.governance import GovernedTools, InvocationContext, ToolCall, ToolPolicyError, ToolSpec
from app.models import Evidence, utcnow


def context(*, allowed=frozenset({"query_metrics"}), max_calls=1, tokens=1000) -> InvocationContext:
    return InvocationContext(run_id=uuid4(), task_id=uuid4(), skill_id="test", skill_version="1",
        allowed_tools=allowed, deadline_at=utcnow() + timedelta(seconds=10), max_tool_calls=max_calls,
        token_budget=tokens, service_name="orders", environment="staging", trace_id="0" * 32)


def call(name="query_metrics", **incident) -> ToolCall:
    value = {"service_name": "orders", "environment": "staging"} | incident
    return ToolCall(tool_name=name, agent_name="metrics", arguments={"incident": value})


def registry(audits=None) -> GovernedTools:
    async def audit(payload): audits.append(payload)
    tools = GovernedTools(audit if audits is not None else None)
    async def handler(_):
        return [Evidence(evidence_id="e1", source_type="METRIC", source="fixture", title="safe",
            content="token=leak should be removed", attributes={"api_key": "leak"})]
    tools.register(ToolSpec(name="query_metrics", description="metrics", input_schema={"type": "object",
        "required": ["incident"], "properties": {"incident": {"type": "object"}}}), handler)
    return tools


async def test_allowlist_budget_scope_and_sanitization() -> None:
    audits = []
    tools = registry(audits)
    ctx = context()
    result = await tools.invoke(call(), ctx)
    assert "leak" not in result.evidence[0].content
    assert result.evidence[0].attributes["api_key"] == "[REDACTED]"
    assert audits[-1]["status"] == "SUCCEEDED"
    with pytest.raises(ToolPolicyError, match="budget"):
        await tools.invoke(call(), ctx)
    with pytest.raises(ToolPolicyError) as error:
        await tools.invoke(call(environment="production"), context())
    assert error.value.code == "SCOPE_DENIED"


async def test_unregistered_and_disallowed_tools_are_denied_and_audited() -> None:
    audits = []
    tools = registry(audits)
    with pytest.raises(ToolPolicyError) as error:
        await tools.invoke(call("rollback_demo_deployment"), context(allowed=frozenset({"rollback_demo_deployment"})))
    assert error.value.code == "TOOL_NOT_REGISTERED"
    assert audits[-1]["policy_decision"] == "DENIED"
