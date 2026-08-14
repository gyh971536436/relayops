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
        """绑定 Core 内部 API 地址与内部 Token，供 Worker 领取任务和上报结果。"""
        self.base_url = base_url.rstrip("/")
        self.token = token
        self._owns_client = client is None
        self.client = client or httpx.AsyncClient(base_url=self.base_url, timeout=8.0)

    @property
    def callback_base_url(self) -> str:
        """返回步骤回调的 Core 基址，与任务 API 共用内部入口。"""
        return self.base_url

    def _headers(self) -> dict[str, str]:
        """构造内部认证头，证明请求来自受信任的 Agent Worker。"""
        return {"X-RelayOps-Internal-Token": self.token}

    async def claim(self, worker_id: str, lease_seconds: int) -> AgentTaskLease | None:
        """向 Core 领取一条带租约的 Agent Task；无任务时返回 None。"""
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
        """续租当前任务并校验 fencing token，防止丢失租约的 Worker 继续执行。"""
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
        """把阶段状态写入 Core Checkpoint，使调查可在租约丢失后恢复。"""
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
        """把治理后的工具调用审计写入 Core，支撑可追溯的只读调查。"""
        response = await self.client.post(
            "/internal/v1/tool-invocations", headers=self._headers(), json=payload,
        )
        response.raise_for_status()

    async def trace(self, payload: dict[str, Any]) -> None:
        """上报低基数 Trace 事件，记录阶段完成、Shadow 对比等编排事实。"""
        response = await self.client.post("/internal/v1/trace-events", headers=self._headers(), json=payload)
        response.raise_for_status()

    async def record_model_call(self, payload: dict[str, Any]) -> None:
        """记录模型调用的哈希与 Token 用量，不保存 Prompt 原文。"""
        response = await self.client.post("/internal/v1/model-calls", headers=self._headers(), json=payload)
        response.raise_for_status()

    async def complete(self, task_id: str, worker_id: str, fencing_token: int) -> None:
        """在 fencing token 校验通过后把任务标为成功，结束租约生命周期。"""
        response = await self.client.post(
            f"/internal/v1/agent-tasks/{task_id}/complete",
            headers=self._headers(),
            json={"worker_id": worker_id, "fencing_token": fencing_token},
        )
        response.raise_for_status()

    async def fail(self, task_id: str, worker_id: str, error: str, *, retryable: bool, fencing_token: int) -> None:
        """上报任务失败；可重试错误会重新入队，Deadline 等错误则终止。"""
        response = await self.client.post(
            f"/internal/v1/agent-tasks/{task_id}/fail",
            headers=self._headers(),
            json={"worker_id": worker_id, "fencing_token": fencing_token, "error": error[:2000], "retryable": retryable},
        )
        response.raise_for_status()

    async def close(self) -> None:
        """关闭本客户端拥有的 HTTP 连接池，避免进程退出时泄漏。"""
        if self._owns_client:
            await self.client.aclose()
