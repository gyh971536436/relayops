"""持久化 Agent Task Worker：领取、续租、执行并上报结果。"""

from __future__ import annotations

import asyncio
from contextlib import suppress
import logging
import socket
from uuid import uuid4

import httpx

from .core_client import CoreClient
from .models import AgentTaskLease
from .stage_runner import DeadlineExceeded, DurableStageRunner
from .telemetry import metrics


logger = logging.getLogger(__name__)


class AgentWorker:
    """从 Core 轮询已租约任务，并在执行期间持续续租。"""
    def __init__(
        self,
        core: CoreClient,
        runner: DurableStageRunner,
        *,
        worker_id: str | None = None,
        lease_seconds: int = 60,
        poll_seconds: float = 0.5,
    ) -> None:
        """绑定 Core 客户端与阶段执行器，并生成可识别的 Worker 身份。"""
        self.core = core
        self.runner = runner
        self.worker_id = worker_id or f"agent-{socket.gethostname()}-{str(uuid4())[:8]}"
        self.lease_seconds = lease_seconds
        self.poll_seconds = poll_seconds
        self._stopping = asyncio.Event()

    async def run_once(self) -> bool:
        """最多处理一个任务，并返回是否成功领取任务。"""
        lease = await self.core.claim(self.worker_id, self.lease_seconds)
        if lease is None:
            return False
        metrics.inc("task_claimed", lease.task.task_type)
        try:
            await self._execute_with_lease(lease)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            metrics.inc("task_failed", type(exc).__name__)
            retryable = not isinstance(exc, (DeadlineExceeded, ValueError))
            try:
                await self.core.fail(
                    str(lease.task.task_id), self.worker_id, str(exc) or type(exc).__name__,
                    retryable=retryable,
                    fencing_token=lease.task.fencing_token,
                )
            except httpx.HTTPError as report_error:
                logger.error("failed to report agent task failure", extra={"error": str(report_error)})
        return True

    async def _execute_with_lease(self, lease: AgentTaskLease) -> None:
        """心跳失败即取消业务协程，防止丢失租约的 Worker 继续消耗下游。"""
        execution = asyncio.create_task(self.runner.execute(lease, self.worker_id))
        heartbeat = asyncio.create_task(
            self._heartbeat_loop(str(lease.task.task_id), lease.task.fencing_token)
        )
        try:
            done, _ = await asyncio.wait({execution, heartbeat}, return_when=asyncio.FIRST_COMPLETED)
            if execution in done:
                heartbeat.cancel()
                with suppress(asyncio.CancelledError):
                    await heartbeat
                await execution
                return
            execution.cancel()
            with suppress(asyncio.CancelledError):
                await execution
            await heartbeat
        finally:
            for task in (execution, heartbeat):
                if not task.done():
                    task.cancel()
            await asyncio.gather(execution, heartbeat, return_exceptions=True)

    async def _heartbeat_loop(self, task_id: str, fencing_token: int) -> None:
        """持续续租当前任务，直到执行完成或协程被取消。"""
        interval = max(2.0, self.lease_seconds / 3)
        while not self._stopping.is_set():
            await asyncio.sleep(interval)
            await self.core.heartbeat(task_id, self.worker_id, self.lease_seconds, fencing_token)

    async def run_forever(self) -> None:
        """持续轮询 Core；没有任务时按轮询间隔等待。"""
        while not self._stopping.is_set():
            try:
                worked = await self.run_once()
            except asyncio.CancelledError:
                raise
            except httpx.HTTPError as exc:
                logger.warning("agent worker cannot reach core", extra={"error": str(exc)})
                worked = False
            except Exception as exc:
                logger.exception("agent worker iteration failed", extra={"error": str(exc)})
                metrics.inc("worker_iteration_failed", type(exc).__name__)
                worked = False
            if not worked:
                try:
                    await asyncio.wait_for(self._stopping.wait(), timeout=self.poll_seconds)
                except TimeoutError:
                    pass

    async def stop(self) -> None:
        """通知轮询和心跳循环在下一个安全点停止。"""
        self._stopping.set()

    async def close(self) -> None:
        """停止轮询并关闭 Runner 与 Core 客户端，供进程退出时回收资源。"""
        await self.stop()
        close_runner = getattr(self.runner, "close", None)
        if close_runner is not None:
            await close_runner()
        await self.core.close()
