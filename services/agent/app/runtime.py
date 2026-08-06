from __future__ import annotations

import asyncio
from uuid import UUID

from .graph import InvestigationGraph
from .models import RunStatus, RunView, StartRunRequest, utcnow
from .repository import MemoryRunRepository


class AgentRuntime:
    def __init__(self, graph: InvestigationGraph, repository: MemoryRunRepository) -> None:
        self.graph = graph
        self.repository = repository
        self._tasks: set[asyncio.Task[None]] = set()

    async def start(self, request: StartRunRequest) -> RunView:
        run = await self.repository.create(request)
        if run.status != RunStatus.PENDING:
            return run
        task = asyncio.create_task(self._execute(request), name=f"agent-run-{request.run_id}")
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return run

    async def execute_and_wait(self, request: StartRunRequest) -> RunView:
        await self.repository.create(request)
        await self._execute(request)
        run = await self.repository.get(request.run_id)
        assert run is not None
        return run

    async def get(self, run_id: UUID) -> RunView | None:
        return await self.repository.get(run_id)

    async def _execute(self, request: StartRunRequest) -> None:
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
