from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any
from uuid import uuid4

import pytest

from app.models import (
    AgentCheckpoint,
    AgentTask,
    AgentTaskLease,
    Diagnosis,
    DurableTaskStatus,
    IncidentContext,
    StageState,
    StartRunRequest,
    utcnow,
)
from app.stage_runner import DurableStageRunner, GRAPH_VERSION
from app.worker import AgentWorker


def task(*, task_type: str = "INVESTIGATION", payload: dict[str, Any] | None = None) -> AgentTask:
    now = utcnow()
    request = StartRunRequest(incident=IncidentContext(
        incident_id=uuid4(), room_id=uuid4(), title="order-service errors",
        severity="SEV1", service_name="order-service", environment="staging",
    ))
    return AgentTask(
        task_id=uuid4(), run_id=request.run_id, task_type=task_type,
        status=DurableTaskStatus.LEASED, input=payload or request.model_dump(mode="json"),
        current_stage="QUEUED", attempt=1, max_attempts=3, available_at=now,
        lease_owner="worker-1", lease_until=now + timedelta(seconds=60),
        deadline_at=now + timedelta(seconds=30), created_at=now, updated_at=now,
    )


class FakeCore:
    callback_base_url = "http://core"
    token = "test-token"

    def __init__(self) -> None:
        self.saved: list[tuple[str, dict[str, Any]]] = []
        self.completed = 0
        self.failed: list[tuple[str, bool]] = []
        self.claimed: AgentTaskLease | None = None

    async def checkpoint(self, task_id: str, worker_id: str, stage: str, graph_version: str, state: dict[str, Any], **_: Any) -> AgentCheckpoint:
        self.saved.append((stage, state))
        now = utcnow()
        return AgentCheckpoint(
            checkpoint_id=uuid4(), run_id=uuid4(), task_id=task_id, sequence=len(self.saved),
            stage=stage, graph_version=graph_version, state=state, state_sha256="test", created_at=now,
        )

    async def complete(self, task_id: str, worker_id: str, fencing_token: int) -> None:
        self.completed += 1

    async def trace(self, payload: dict[str, Any]) -> None:
        return None

    async def claim(self, worker_id: str, lease_seconds: int) -> AgentTaskLease | None:
        value, self.claimed = self.claimed, None
        return value

    async def heartbeat(self, task_id: str, worker_id: str, lease_seconds: int, fencing_token: int) -> AgentTask:
        raise AssertionError("short test task should not heartbeat")

    async def fail(self, task_id: str, worker_id: str, error: str, *, retryable: bool, fencing_token: int) -> None:
        self.failed.append((error, retryable))

    async def close(self) -> None:
        return None


class FakeGraph:
    def __init__(self) -> None:
        self.stages: list[str] = []
        self.fencing_tokens: list[int] = []

    async def run_stage(self, stage: str, state: StageState, **_: Any) -> StageState:
        self.stages.append(stage)
        self.fencing_tokens.append(state.request.fencing_token)
        if stage == "DIAGNOSE":
            state.diagnosis = Diagnosis(
                summary="release regression", root_cause_hypothesis="bad release", confidence=0.9,
                evidence_ids=[], recommended_action="rollback",
            )
        return state


class FakeVerifier:
    async def verify(self, request: Any) -> Any:
        raise AssertionError("verification was not expected")


async def test_stage_runner_resumes_after_aggregate_checkpoint() -> None:
    core = FakeCore()
    graph = FakeGraph()
    value = task()
    state = StageState(request=StartRunRequest.model_validate(value.input), plan=["metrics_agent"])
    checkpoint = AgentCheckpoint(
        checkpoint_id=uuid4(), run_id=value.run_id, task_id=value.task_id, sequence=3,
        stage="AGGREGATE", graph_version=GRAPH_VERSION, state=state.model_dump(mode="json"),
        state_sha256="existing", created_at=utcnow(),
    )
    runner = DurableStageRunner(graph, FakeVerifier(), core)  # type: ignore[arg-type]

    await runner.execute(AgentTaskLease(task=value, checkpoint=checkpoint), "worker-1")

    assert graph.stages == ["DIAGNOSE"]
    assert graph.fencing_tokens == [value.fencing_token]
    assert [stage for stage, _ in core.saved] == ["DIAGNOSE", "COMPLETE"]
    assert core.completed == 1


class FailingRunner:
    async def execute(self, lease: AgentTaskLease, worker_id: str) -> None:
        raise RuntimeError("temporary core callback failure")


async def test_worker_reports_retryable_failure() -> None:
    core = FakeCore()
    core.claimed = AgentTaskLease(task=task())
    worker = AgentWorker(core, FailingRunner(), worker_id="worker-1")  # type: ignore[arg-type]

    assert await worker.run_once() is True
    assert core.failed == [("temporary core callback failure", True)]


async def test_lost_heartbeat_cancels_inflight_execution() -> None:
    cancelled = False

    class SlowRunner:
        async def execute(self, lease: AgentTaskLease, worker_id: str) -> None:
            nonlocal cancelled
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                cancelled = True
                raise

    class LostLeaseWorker(AgentWorker):
        async def _heartbeat_loop(self, task_id: str, fencing_token: int) -> None:
            await asyncio.sleep(0)
            raise RuntimeError("lease lost")

    core = FakeCore()
    worker = LostLeaseWorker(core, SlowRunner(), worker_id="worker-1")  # type: ignore[arg-type]
    with pytest.raises(RuntimeError, match="lease lost"):
        await worker._execute_with_lease(AgentTaskLease(task=task()))
    assert cancelled is True


async def test_parent_cancellation_reaps_execution_and_heartbeat() -> None:
    cancelled = asyncio.Event()

    class SlowRunner:
        async def execute(self, lease: AgentTaskLease, worker_id: str) -> None:
            try:
                await asyncio.sleep(10)
            finally:
                cancelled.set()

    core = FakeCore()
    worker = AgentWorker(core, SlowRunner(), worker_id="worker-1")  # type: ignore[arg-type]
    parent = asyncio.create_task(worker._execute_with_lease(AgentTaskLease(task=task())))
    await asyncio.sleep(0)
    parent.cancel()
    with pytest.raises(asyncio.CancelledError):
        await parent
    assert cancelled.is_set()
