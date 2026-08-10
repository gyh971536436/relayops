from __future__ import annotations

import asyncio
import logging
import socket
from uuid import uuid4

import httpx

from .core_client import CoreClient
from .stage_runner import DeadlineExceeded, DurableStageRunner
from .telemetry import metrics


logger = logging.getLogger(__name__)


class AgentWorker:
    def __init__(
        self,
        core: CoreClient,
        runner: DurableStageRunner,
        *,
        worker_id: str | None = None,
        lease_seconds: int = 60,
        poll_seconds: float = 0.5,
    ) -> None:
        self.core = core
        self.runner = runner
        self.worker_id = worker_id or f"agent-{socket.gethostname()}-{str(uuid4())[:8]}"
        self.lease_seconds = lease_seconds
        self.poll_seconds = poll_seconds
        self._stopping = asyncio.Event()

    async def run_once(self) -> bool:
        lease = await self.core.claim(self.worker_id, self.lease_seconds)
        if lease is None:
            return False
        metrics.inc("task_claimed", lease.task.task_type)
        heartbeat = asyncio.create_task(self._heartbeat_loop(str(lease.task.task_id)))
        try:
            await self.runner.execute(lease, self.worker_id)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            metrics.inc("task_failed", type(exc).__name__)
            retryable = not isinstance(exc, (DeadlineExceeded, ValueError))
            try:
                await self.core.fail(
                    str(lease.task.task_id), self.worker_id, str(exc) or type(exc).__name__,
                    retryable=retryable,
                )
            except httpx.HTTPError as report_error:
                logger.error("failed to report agent task failure", extra={"error": str(report_error)})
        finally:
            heartbeat.cancel()
            await asyncio.gather(heartbeat, return_exceptions=True)
        return True

    async def _heartbeat_loop(self, task_id: str) -> None:
        interval = max(2.0, self.lease_seconds / 3)
        while not self._stopping.is_set():
            await asyncio.sleep(interval)
            await self.core.heartbeat(task_id, self.worker_id, self.lease_seconds)

    async def run_forever(self) -> None:
        while not self._stopping.is_set():
            try:
                worked = await self.run_once()
            except httpx.HTTPError as exc:
                logger.warning("agent worker cannot reach core", extra={"error": str(exc)})
                worked = False
            if not worked:
                try:
                    await asyncio.wait_for(self._stopping.wait(), timeout=self.poll_seconds)
                except TimeoutError:
                    pass

    async def stop(self) -> None:
        self._stopping.set()

    async def close(self) -> None:
        await self.stop()
        await self.core.close()
