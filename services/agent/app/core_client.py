"""Agent 到 Core 的异步 HTTP 客户端，封装内部任务和回调契约。"""

from __future__ import annotations

from typing import Any

import httpx

from .models import AgentCheckpoint, AgentTask, AgentTaskLease


class CoreClient:
    def __init__(
        self,
        base_url: str,
        token: str,
        *,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.token = token
        self._owns_client = client is None
        self.client = client or httpx.AsyncClient(base_url=self.base_url, timeout=8.0)

    @property
    def callback_base_url(self) -> str:
        return self.base_url

    def _headers(self) -> dict[str, str]:
        return {"X-RelayOps-Internal-Token": self.token}

    async def claim(self, worker_id: str, lease_seconds: int) -> AgentTaskLease | None:
        response = await self.client.post(
            "/internal/v1/agent-tasks/claim",
            headers=self._headers(),
            json={"worker_id": worker_id, "lease_seconds": lease_seconds},
        )
        if response.status_code == 204:
            return None
        response.raise_for_status()
        return AgentTaskLease.model_validate(response.json()["data"])

    async def heartbeat(self, task_id: str, worker_id: str, lease_seconds: int, fencing_token: int) -> AgentTask:
        response = await self.client.post(
            f"/internal/v1/agent-tasks/{task_id}/heartbeat",
            headers=self._headers(),
            json={"worker_id": worker_id, "lease_seconds": lease_seconds, "fencing_token": fencing_token},
        )
        response.raise_for_status()
        return AgentTask.model_validate(response.json()["data"])

    async def checkpoint(
        self,
        task_id: str,
        worker_id: str,
        stage: str,
        graph_version: str,
        state: dict[str, Any],
        *,
        skill_id: str | None = None,
        skill_version: str | None = None,
        manifest_sha256: str | None = None,
        fencing_token: int,
    ) -> AgentCheckpoint:
        response = await self.client.post(
            f"/internal/v1/agent-tasks/{task_id}/checkpoints",
            headers=self._headers(),
            json={
                "worker_id": worker_id,
                "fencing_token": fencing_token,
                "stage": stage,
                "graph_version": graph_version,
                "state": state,
                "skill_id": skill_id,
                "skill_version": skill_version,
                "manifest_sha256": manifest_sha256,
            },
        )
        response.raise_for_status()
        return AgentCheckpoint.model_validate(response.json()["data"])

    async def record_tool_invocation(self, payload: dict[str, Any]) -> None:
        response = await self.client.post(
            "/internal/v1/tool-invocations", headers=self._headers(), json=payload,
        )
        response.raise_for_status()

    async def trace(self, payload: dict[str, Any]) -> None:
        response = await self.client.post("/internal/v1/trace-events", headers=self._headers(), json=payload)
        response.raise_for_status()

    async def record_model_call(self, payload: dict[str, Any]) -> None:
        response = await self.client.post("/internal/v1/model-calls", headers=self._headers(), json=payload)
        response.raise_for_status()

    async def complete(self, task_id: str, worker_id: str, fencing_token: int) -> None:
        response = await self.client.post(
            f"/internal/v1/agent-tasks/{task_id}/complete",
            headers=self._headers(),
            json={"worker_id": worker_id, "fencing_token": fencing_token},
        )
        response.raise_for_status()

    async def fail(self, task_id: str, worker_id: str, error: str, *, retryable: bool, fencing_token: int) -> None:
        response = await self.client.post(
            f"/internal/v1/agent-tasks/{task_id}/fail",
            headers=self._headers(),
            json={"worker_id": worker_id, "fencing_token": fencing_token, "error": error[:2000], "retryable": retryable},
        )
        response.raise_for_status()

    async def close(self) -> None:
        if self._owns_client:
            await self.client.aclose()
