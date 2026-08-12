"""演示 Runtime 使用的线程安全内存 Agent Run Repository。"""

import asyncio
from copy import deepcopy
from datetime import datetime
from uuid import UUID

from .models import Diagnosis, InvestigationResult, RunStatus, RunView, StartRunRequest, utcnow


class MemoryRunRepository:
    """开发环境 Repository；Core/PostgreSQL 仍然是持久化事实来源。"""

    def __init__(self) -> None:
        self._runs: dict[UUID, RunView] = {}
        self._lock = asyncio.Lock()

    async def create(self, request: StartRunRequest) -> RunView:
        async with self._lock:
            if request.run_id in self._runs:
                return deepcopy(self._runs[request.run_id])
            run = RunView(
                run_id=request.run_id,
                status=RunStatus.PENDING,
                current_step="queued",
                incident=request.incident,
                started_at=utcnow(),
            )
            self._runs[request.run_id] = run
            return deepcopy(run)

    async def get(self, run_id: UUID) -> RunView | None:
        async with self._lock:
            run = self._runs.get(run_id)
            return deepcopy(run) if run else None

    async def update(
        self,
        run_id: UUID,
        *,
        status: RunStatus | None = None,
        current_step: str | None = None,
        results: list[InvestigationResult] | None = None,
        diagnosis: Diagnosis | None = None,
        error: str | None = None,
        finished_at: datetime | None = None,
    ) -> RunView:
        async with self._lock:
            run = self._runs[run_id]
            if status is not None:
                run.status = status
            if current_step is not None:
                run.current_step = current_step
            if results is not None:
                run.results = results
            if diagnosis is not None:
                run.diagnosis = diagnosis
            if error is not None:
                run.error = error
            if finished_at is not None:
                run.finished_at = finished_at
            return deepcopy(run)
