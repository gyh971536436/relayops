"""持久化阶段执行器，根据 Core Checkpoint 恢复 Agent 工作。"""

from __future__ import annotations

import asyncio
import os
from datetime import datetime, timezone

from .core_client import CoreClient
from .graph import InvestigationGraph
from .dynamic_graph import DynamicInvestigationGraph, compare_shadow
from .models import AgentTaskLease, StageState, StartRunRequest, StartVerificationRequest
from .verification import RecoveryVerifier
from .telemetry import metrics


GRAPH_VERSION = "durable-v2-dynamic-shadow-v1"
INVESTIGATION_STAGES = ("PLAN", "INVESTIGATE", "AGGREGATE", "DIAGNOSE", "COMPLETE")


class DeadlineExceeded(RuntimeError):
    pass


class DurableStageRunner:
    def __init__(
        self,
        graph: InvestigationGraph,
        verifier: RecoveryVerifier,
        core: CoreClient,
        dynamic: DynamicInvestigationGraph | None = None,
    ) -> None:
        """注入官方调查图、验证器与 Core 客户端；可选挂上 Shadow LangGraph。"""
        self.graph = graph
        self.verifier = verifier
        self.core = core
        self.dynamic = dynamic
        self.dynamic_mode = os.getenv("AGENT_DYNAMIC_GRAPH_MODE", "off").lower()
        if self.dynamic_mode not in {"off", "shadow"}:
            raise ValueError("durable worker supports AGENT_DYNAMIC_GRAPH_MODE=off|shadow; primary requires quality-gate promotion")

    def _remaining_seconds(self, lease: AgentTaskLease) -> float:
        """计算任务 Deadline 剩余秒数，防止租约内执行越过事故调查时限。"""
        deadline = lease.task.deadline_at
        if deadline.tzinfo is None:
            deadline = deadline.replace(tzinfo=timezone.utc)
        return (deadline - datetime.now(timezone.utc)).total_seconds()

    def _callback_url(self, run_id: object) -> str:
        """构造指向 Core 的步骤回调地址，用于把阶段进度写入持久化 Run。"""
        return f"{self.core.callback_base_url}/internal/v1/agent-runs/{run_id}/steps"

    async def execute(self, lease: AgentTaskLease, worker_id: str) -> None:
        """按任务类型分发调查或验证，是 Worker 领取租约后的唯一执行入口。"""
        if self._remaining_seconds(lease) <= 0:
            raise DeadlineExceeded("agent run deadline exceeded before task execution")
        if lease.task.task_type == "INVESTIGATION":
            await self._investigate(lease, worker_id)
            return
        if lease.task.task_type == "VERIFICATION":
            await self._verify(lease, worker_id)
            return
        raise ValueError(f"unsupported task type: {lease.task.task_type}")

    async def _investigate(self, lease: AgentTaskLease, worker_id: str) -> None:
        """从 Checkpoint 恢复调查图，逐阶段执行并在每阶段后写入 Core Checkpoint。"""
        request = StartRunRequest.model_validate(lease.task.input)
        request = request.model_copy(update={
            "task_id": lease.task.task_id,
            "fencing_token": lease.task.fencing_token,
            "trace_id": request.trace_id or str(lease.task.run_id).replace("-", ""),
        })
        if lease.checkpoint is None:
            state = StageState(request=request)
            completed_stage = None
        else:
            if lease.checkpoint.graph_version != GRAPH_VERSION:
                raise ValueError(
                    f"checkpoint graph version {lease.checkpoint.graph_version!r} is incompatible with {GRAPH_VERSION!r}"
                )
            state = StageState.model_validate(lease.checkpoint.state)
            if lease.checkpoint.skill_id:
                manifest = self.graph.catalog.get(lease.checkpoint.skill_id)
                if lease.checkpoint.skill_version != manifest.version or lease.checkpoint.manifest_sha256 != manifest.manifest_sha256:
                    raise ValueError("checkpoint skill manifest is incompatible with the active catalog")
            # Checkpoint 中的 token 属于旧 Lease；恢复时必须覆盖为本次 Claim 的 fencing token。
            state = state.model_copy(update={"request": request})
            completed_stage = lease.checkpoint.stage

        start_index = 0 if completed_stage is None else INVESTIGATION_STAGES.index(completed_stage) + 1
        for stage in INVESTIGATION_STAGES[start_index:]:
            remaining = self._remaining_seconds(lease)
            if remaining <= 0:
                raise DeadlineExceeded("agent run deadline exceeded")
            if stage != "COMPLETE":
                async with asyncio.timeout(remaining):
                    state = await self.graph.run_stage(
                        stage,
                        state,
                        callback_url=self._callback_url(request.run_id),
                        callback_token=self.core.token,
                        parent_deadline_at=lease.task.deadline_at,
                    )
                if stage == "DIAGNOSE" and self.dynamic is not None and self.dynamic_mode == "shadow":
                    shadow_remaining = self._remaining_seconds(lease)
                    if shadow_remaining <= 0:
                        raise DeadlineExceeded("agent run deadline exceeded before dynamic shadow")
                    shadow_request = request.model_copy(update={"limits": request.limits.model_copy(update={
                        "deadline_seconds": max(3, min(request.limits.deadline_seconds, int(shadow_remaining))),
                    })})
                    async with asyncio.timeout(shadow_remaining):
                        candidate = await self.dynamic.run(shadow_request, mode="shadow")
                    comparison = compare_shadow(state, candidate)
                    metrics.inc("dynamic_shadow_root_cause", "match" if comparison.same_root_cause else "changed")
                    metrics.inc("dynamic_shadow_citations", "match" if comparison.same_citations else "changed")
                    state = state.model_copy(update={
                        "dynamic_graph_ref": candidate.checkpoint_id,
                        "dynamic_shadow_report": comparison.model_dump(mode="json"),
                    })
                    await self.core.trace({
                        "trace_id": request.trace_id,
                        "run_id": str(request.run_id),
                        "task_id": str(lease.task.task_id),
                        "event_key": "dynamic_graph.shadow",
                        "event_type": "SHADOW_COMPARISON",
                        "stage": "DIAGNOSE",
                        "status": "SUCCEEDED",
                        "attributes": comparison.model_dump(mode="json"),
                    })
            await self.core.trace({
                "trace_id": request.trace_id, "run_id": str(request.run_id), "task_id": str(lease.task.task_id),
                "event_key": f"stage.{stage}", "event_type": "STAGE_COMPLETED", "stage": stage,
                "skill_id": state.skill.skill_id if state.skill else None,
                "skill_version": state.skill.version if state.skill else None,
                "status": "SUCCEEDED", "attributes": {"tool_calls_used": state.tool_calls_used, "token_usage": state.token_usage},
            })
            await self.core.checkpoint(
                str(lease.task.task_id), worker_id, stage, GRAPH_VERSION,
                state.model_dump(mode="json", exclude={"request": {"callback_url", "callback_token", "callback_required"}}),
                skill_id=state.skill.skill_id if state.skill else None,
                skill_version=state.skill.version if state.skill else None,
                manifest_sha256=state.skill.manifest_sha256 if state.skill else None,
                fencing_token=lease.task.fencing_token,
            )
        await self.core.complete(str(lease.task.task_id), worker_id, lease.task.fencing_token)

    async def close(self) -> None:
        """关闭 Shadow LangGraph 的 SQLite Checkpointer，避免进程退出时泄漏连接。"""
        if self.dynamic is not None:
            await self.dynamic.saver.close()

    async def _verify(self, lease: AgentTaskLease, worker_id: str) -> None:
        """执行只读恢复验证并写入 VERIFY Checkpoint，用于动作后的 SLO 确认。"""
        payload = dict(lease.task.input)
        payload.update({
            "callback_url": self._callback_url(lease.task.run_id),
            "callback_token": self.core.token,
            "callback_required": True,
            "task_id": lease.task.task_id,
            "fencing_token": lease.task.fencing_token,
        })
        request = StartVerificationRequest.model_validate(payload)
        remaining = self._remaining_seconds(lease)
        if remaining <= 0:
            raise DeadlineExceeded("verification deadline exceeded")
        async with asyncio.timeout(remaining):
            result = await self.verifier.verify(request)
        await self.core.checkpoint(
            str(lease.task.task_id), worker_id, "VERIFY", GRAPH_VERSION,
            {"request": {"run_id": str(request.run_id), "tool_call_id": str(request.tool_call_id)},
             "result": result.model_dump(mode="json")},
            fencing_token=lease.task.fencing_token,
        )
        await self.core.complete(str(lease.task.task_id), worker_id, lease.task.fencing_token)
