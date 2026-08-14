"""只读 Tool Gateway 的 bulkhead、熔断、短缓存和 singleflight。"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Awaitable, Callable

from .governance import ToolInvocationResult
from .telemetry import metrics


class BulkheadFull(RuntimeError):
    """工具并发舱已满，调用方应快速降级而不是无限等待。"""


class CircuitOpen(RuntimeError):
    """下游连续失败后熔断，恢复窗口结束前不再发送请求。"""


@dataclass(frozen=True)
class ResiliencePolicy:
    max_concurrency: int = 8
    acquire_timeout_seconds: float = 0.05
    failure_threshold: int = 3
    recovery_seconds: float = 5.0
    cache_ttl_seconds: float = 2.0
    max_cache_entries: int = 1024

    def __post_init__(self) -> None:
        """校验并发、阈值和缓存容量为正，避免弹性保护被错误配置关掉。"""
        if self.max_concurrency < 1 or self.failure_threshold < 1 or self.max_cache_entries < 1:
            raise ValueError("resilience concurrency and threshold must be positive")
        if min(self.acquire_timeout_seconds, self.recovery_seconds, self.cache_ttl_seconds) < 0:
            raise ValueError("resilience durations cannot be negative")


class ResilientToolExecutor:
    """进程内保护单个 Agent 实例；分布式任务上限仍由 Core/PostgreSQL 决定。"""

    def __init__(self, policy: ResiliencePolicy | None = None) -> None:
        """初始化进程内舱壁、熔断、短缓存和 in-flight 去重状态。"""
        self.policy = policy or ResiliencePolicy()
        self._bulkheads: dict[str, asyncio.Semaphore] = {}
        self._failures: dict[str, int] = {}
        self._open_until: dict[str, float] = {}
        self._cache: dict[str, tuple[float, ToolInvocationResult]] = {}
        self._inflight: dict[str, asyncio.Task[ToolInvocationResult]] = {}
        self._lock = asyncio.Lock()

    async def execute(
        self,
        *,
        tool_name: str,
        cache_key: str,
        invocation_key: str,
        operation: Callable[[], Awaitable[ToolInvocationResult]],
    ) -> ToolInvocationResult:
        """对相同只读调用做缓存与 singleflight，并在熔断打开时快速拒绝。"""
        now = time.monotonic()
        cached = self._cache.get(cache_key)
        if cached is not None and cached[0] > now:
            metrics.inc("tool_cache", "hit")
            return cached[1].model_copy(update={"invocation_key": invocation_key, "latency_ms": 0})
        if self._open_until.get(tool_name, 0) > now:
            metrics.inc("tool_circuit", "open_reject")
            raise CircuitOpen(f"circuit open for {tool_name}")

        async with self._lock:
            existing = self._inflight.get(cache_key)
            if existing is None:
                existing = asyncio.create_task(self._guarded(tool_name, cache_key, operation))
                self._inflight[cache_key] = existing
            else:
                metrics.inc("tool_singleflight", "shared")
        try:
            result = await asyncio.shield(existing)
            return result.model_copy(update={"invocation_key": invocation_key})
        finally:
            if existing.done():
                async with self._lock:
                    if self._inflight.get(cache_key) is existing:
                        self._inflight.pop(cache_key, None)

    async def _guarded(self, tool_name: str, cache_key: str, operation: Callable[[], Awaitable[ToolInvocationResult]]) -> ToolInvocationResult:
        """在舱壁内执行真实调用，按失败次数打开熔断并把成功结果写入短缓存。"""
        semaphore = self._bulkheads.setdefault(tool_name, asyncio.Semaphore(self.policy.max_concurrency))
        try:
            await asyncio.wait_for(semaphore.acquire(), timeout=self.policy.acquire_timeout_seconds)
        except TimeoutError as exc:
            metrics.inc("tool_bulkhead", "rejected")
            raise BulkheadFull(f"bulkhead full for {tool_name}") from exc
        try:
            result = await operation()
        except Exception:
            failures = self._failures.get(tool_name, 0) + 1
            self._failures[tool_name] = failures
            if failures >= self.policy.failure_threshold:
                self._open_until[tool_name] = time.monotonic() + self.policy.recovery_seconds
                metrics.inc("tool_circuit", "opened")
            raise
        else:
            self._failures[tool_name] = 0
            self._open_until.pop(tool_name, None)
            now = time.monotonic()
            self._cache = {key: value for key, value in self._cache.items() if value[0] > now}
            if len(self._cache) >= self.policy.max_cache_entries:
                oldest = min(self._cache, key=lambda key: self._cache[key][0])
                self._cache.pop(oldest, None)
            self._cache[cache_key] = (time.monotonic() + self.policy.cache_ttl_seconds, result)
            return result
        finally:
            semaphore.release()

    def circuit_state(self, tool_name: str) -> str:
        """返回指定工具当前熔断状态，供测试与排障观察。"""
        return "OPEN" if self._open_until.get(tool_name, 0) > time.monotonic() else "CLOSED"

    @property
    def cache_size(self) -> int:
        """返回当前短缓存条目数，用于验证硬上限。"""
        return len(self._cache)
