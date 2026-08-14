"""阶段 3 Tool Gateway 过载保护测试。"""

import asyncio

import pytest

from app.governance import ToolInvocationResult
from app.resilience import CircuitOpen, ResiliencePolicy, ResilientToolExecutor


def result() -> ToolInvocationResult:
    return ToolInvocationResult(invocation_key="source", status="SUCCEEDED", latency_ms=1)


async def test_singleflight_and_cache_share_identical_read() -> None:
    executor = ResilientToolExecutor(ResiliencePolicy(cache_ttl_seconds=10))
    calls = 0

    async def operation() -> ToolInvocationResult:
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.01)
        return result()

    first, second = await asyncio.gather(
        executor.execute(tool_name="metrics", cache_key="same", invocation_key="a", operation=operation),
        executor.execute(tool_name="metrics", cache_key="same", invocation_key="b", operation=operation),
    )
    cached = await executor.execute(tool_name="metrics", cache_key="same", invocation_key="c", operation=operation)
    assert calls == 1
    assert [first.invocation_key, second.invocation_key, cached.invocation_key] == ["a", "b", "c"]


async def test_repeated_dependency_failure_opens_circuit() -> None:
    executor = ResilientToolExecutor(ResiliencePolicy(failure_threshold=2, recovery_seconds=10))

    async def failing() -> ToolInvocationResult:
        raise ConnectionError("down")

    for key in ("one", "two"):
        with pytest.raises(ConnectionError):
            await executor.execute(tool_name="logs", cache_key=key, invocation_key=key, operation=failing)
    assert executor.circuit_state("logs") == "OPEN"
    with pytest.raises(CircuitOpen):
        await executor.execute(tool_name="logs", cache_key="three", invocation_key="three", operation=failing)


async def test_cache_has_hard_entry_limit() -> None:
    executor = ResilientToolExecutor(ResiliencePolicy(cache_ttl_seconds=10, max_cache_entries=2))

    async def operation() -> ToolInvocationResult:
        return result()

    for key in ("one", "two", "three"):
        await executor.execute(tool_name="metrics", cache_key=key, invocation_key=key, operation=operation)
    assert executor.cache_size == 2
