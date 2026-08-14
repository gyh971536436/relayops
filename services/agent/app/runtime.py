"""Agent Run 生命周期：调度、执行和持久化状态更新。"""

from __future__ import annotations

import asyncio
from uuid import UUID

from .graph import InvestigationGraph
from .models import RunStatus, RunView, StartRunRequest, utcnow
from .repository import MemoryRunRepository


class AgentRuntime:
    """负责启动、等待、查询和持久化 Agent 调查。"""
    def __init__(self, graph: InvestigationGraph, repository: MemoryRunRepository) -> None:
        """绑定调查图与内存 Repository，管理非持久化演示 Run 的生命周期。"""
        self.graph = graph
        self.repository = repository
        self._tasks: dict[UUID, asyncio.Task[None]] = {}
        self._lock = asyncio.Lock()

    async def _task_for(self, request: StartRunRequest) -> asyncio.Task[None] | None:
        """同一 run_id 只允许一个执行协程，避免重复 Tool 调用和 Sink 相互覆盖。"""
        async with self._lock:
            current = await self.repository.get(request.run_id)
            if current is None or current.status != RunStatus.PENDING:
                return self._tasks.get(request.run_id)
            task = self._tasks.get(request.run_id)
            if task is None:
                task = asyncio.create_task(self._execute(request), name=f"agent-run-{request.run_id}")
                self._tasks[request.run_id] = task
                task.add_done_callback(lambda completed, run_id=request.run_id: self._discard(run_id, completed))
            return task

    def _discard(self, run_id: UUID, task: asyncio.Task[None]) -> None:
        """执行协程结束后从登记表移除，避免关闭时误取消已完成任务。"""
        if self._tasks.get(run_id) is task:
            self._tasks.pop(run_id, None)

    async def start(self, request: StartRunRequest) -> RunView:
        """创建 Pending Run，并调度异步图执行。"""
        run = await self.repository.create(request)
        if run.status != RunStatus.PENDING:
            return run
        await self._task_for(request)
        return run

    async def execute_and_wait(self, request: StartRunRequest) -> RunView:
        """为显式等待调用方和测试同步执行一次 Run。"""
        run = await self.repository.create(request)
        if run.status not in {RunStatus.SUCCEEDED, RunStatus.PARTIAL, RunStatus.FAILED, RunStatus.TIMED_OUT, RunStatus.CANCELLED}:
            task = await self._task_for(request)
            if task is not None:
                await asyncio.shield(task)
        run = await self.repository.get(request.run_id)
        assert run is not None
        return run

    async def get(self, run_id: UUID) -> RunView | None:
        """返回 Run 最新的持久化视图。"""
        return await self.repository.get(run_id)

    async def _execute(self, request: StartRunRequest) -> None:
        """把图执行成功、超时和异常映射为持久化 Run 状态。"""
        await self.repository.update(request.run_id, status=RunStatus.RUNNING, current_step="coordinator.plan")
        try:
            state = await self.graph.run(request)
            results = state.get("results", [])
            final_status = RunStatus.PARTIAL if any(item.status != RunStatus.SUCCEEDED for item in results) else RunStatus.SUCCEEDED
            await self.repository.update(
                request.run_id, status=final_status, current_step="completed",
                results=results, diagnosis=state["diagnosis"], finished_at=utcnow(),
            )
        except TimeoutError:
            await self.repository.update(request.run_id, status=RunStatus.TIMED_OUT, current_step="timed_out", error="run deadline exceeded", finished_at=utcnow())
        except Exception as exc:
            await self.repository.update(request.run_id, status=RunStatus.FAILED, current_step="failed", error=str(exc), finished_at=utcnow())

    async def close(self) -> None:
        """应用关闭时取消并回收所有非持久化演示 Run。"""
        tasks = list(self._tasks.values())
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
