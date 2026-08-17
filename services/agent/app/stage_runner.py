"""持久化阶段执行器，根据 Core Checkpoint 恢复 Agent 工作。"""

from __future__ import annotations

import asyncio
import os
from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Literal

from .core_client import CoreClient
from .graph import InvestigationGraph
from .dynamic_graph import DynamicInvestigationGraph
from .langgraph_checkpoint import LANGGRAPH_GRAPH_VERSION
from .models import AgentTaskLease, StageState, StartRunRequest, StartVerificationRequest
from .verification import RecoveryVerifier


LEGACY_GRAPH_VERSION = "durable-v2-dynamic-shadow-v1"
GRAPH_VERSION = LANGGRAPH_GRAPH_VERSION
INVESTIGATION_STAGES = ("PLAN", "INVESTIGATE", "AGGREGATE", "DIAGNOSE", "COMPLETE")


def resolve_graph_mode(environ: Mapping[str, str] | None = None) -> Literal["legacy", "langgraph"]:
    """解析调查编排模式，并把阶段 0 的旧变量迁移到两态配置。

    `AGENT_GRAPH_MODE` 是当前契约；旧的 `AGENT_DYNAMIC_GRAPH_MODE=off|shadow`
    只保留为兼容读取，shadow 不再进入在线 Worker，离线比较由 evals 负责。
    """
    values = environ if environ is not None else os.environ
    configured = values.get("AGENT_GRAPH_MODE")
    if configured:
        mode = configured.strip().lower()
        if mode not in {"legacy", "langgraph"}:
            raise ValueError("AGENT_GRAPH_MODE must be legacy or langgraph")
        return mode  # type: ignore[return-value]
    old = values.get("AGENT_DYNAMIC_GRAPH_MODE", "off").strip().lower()
    if old in {"off", "shadow"}:
        return "legacy"
    if old in {"primary", "langgraph"}:
        return "langgraph"
    raise ValueError("AGENT_DYNAMIC_GRAPH_MODE must be off|shadow|primary for legacy compatibility")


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
        """注入调查图、验证器与 Core 客户端，选择 Legacy 或 LangGraph Primary。"""
        self.graph = graph
        self.verifier = verifier
        self.core = core
        self.dynamic = dynamic
        self.graph_mode = resolve_graph_mode()
        # 保留属性名，降低旧测试与外部脚本的迁移成本；它不再驱动在线 shadow。
        self.dynamic_mode = "primary" if self.graph_mode == "langgraph" else "off"
        if self.graph_mode == "langgraph" and self.dynamic is None:
            raise ValueError("AGENT_GRAPH_MODE=langgraph requires a LangGraph runtime")

    def _remaining_seconds(self, lease: AgentTaskLease) -> float:
        """计算任务 Deadline 剩余秒数，防止租约内执行越过事故调查时限。"""
        deadline = lease.task.deadline_at
        if deadline.tzinfo is None:
            deadline = deadline.replace(tzinfo=timezone.utc)
        return (deadline - datetime.now(timezone.utc)).total_seconds()

    def _callback_url(self, run_id: object) -> str:
        """构造指向 Core 的步骤回调地址，用于把阶段进度写入持久化 Run。"""
        return f"{self.core.callback_base_url}/internal/v1/agent-runs/{run_id}/steps"

    async def prepare(self) -> None:
        """在 Worker 启动前完成共享 Checkpointer setup，避免首个任务才发现数据库不可用。"""
        if self.dynamic is None:
            return
        setup = getattr(self.dynamic.saver, "setup", None)
        if setup is not None:
            await setup()
        health_check = getattr(self.dynamic.saver, "health_check", None)
        if health_check is not None and not await health_check():
            raise RuntimeError("LangGraph checkpoint PostgreSQL is not ready")

    async def checkpoint_ready(self) -> bool:
        """为 Agent readiness probe 提供 Checkpointer 健康状态。"""
        if self.dynamic is None:
            return True
        health_check = getattr(self.dynamic.saver, "health_check", None)
        return True if health_check is None else bool(await health_check())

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
            allowed_versions = {GRAPH_VERSION}
            if self.graph_mode == "legacy":
                allowed_versions.add(LEGACY_GRAPH_VERSION)
            if lease.checkpoint.graph_version not in allowed_versions:
                raise ValueError(
                    f"checkpoint graph version {lease.checkpoint.graph_version!r} is incompatible with mode {self.graph_mode!r}"
                )
            state = StageState.model_validate(lease.checkpoint.state)
            if self.graph_mode == "langgraph" and state.graph_mode != "langgraph":
                raise ValueError("a Legacy checkpoint cannot be resumed by LangGraph Primary")
            if lease.checkpoint.skill_id:
                manifest = self.graph.catalog.get(lease.checkpoint.skill_id)
                if lease.checkpoint.skill_version != manifest.version or lease.checkpoint.manifest_sha256 != manifest.manifest_sha256:
                    raise ValueError("checkpoint skill manifest is incompatible with the active catalog")
            # Checkpoint 中的 token 属于旧 Lease；恢复时必须覆盖为本次 Claim 的 fencing token。
            state = state.model_copy(update={"request": request})
            completed_stage = lease.checkpoint.stage

        if self.graph_mode == "langgraph":
            await self._investigate_langgraph(lease, worker_id, request, state, completed_stage)
            return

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

    async def _investigate_langgraph(
        self,
        lease: AgentTaskLease,
        worker_id: str,
        request: StartRunRequest,
        state: StageState,
        completed_stage: str | None,
    ) -> None:
        """执行或恢复 LangGraph Primary，Core 仍是业务 Checkpoint 与审批事实源。"""
        if self.dynamic is None:
            raise RuntimeError("LangGraph Primary is not initialized")
        if completed_stage == "COMPLETE":
            await self.core.complete(str(lease.task.task_id), worker_id, lease.task.fencing_token)
            return
        remaining = self._remaining_seconds(lease)
        if remaining <= 0:
            raise DeadlineExceeded("agent run deadline exceeded before LangGraph Primary")
        primary_request = request.model_copy(update={"limits": request.limits.model_copy(update={
            "deadline_seconds": max(3, min(request.limits.deadline_seconds, int(remaining))),
        })})
        async with asyncio.timeout(remaining):
            result = await self.dynamic.run(
                primary_request,
                mode="primary",
                approval_mode="core",
                callback_url=self._callback_url(request.run_id),
                callback_token=self.core.token,
                # 无论 Core Checkpoint 是否已经落盘，都尝试从同一 thread_id 恢复。
                resume_existing=True,
            )
        control = result.control
        state = result.artifact.model_copy(update={
            "graph_mode": "langgraph",
            "langgraph_checkpoint_id": result.checkpoint_id,
            "dynamic_graph_ref": result.checkpoint_id,
            "dynamic_control": {
                key: control.get(key)
                for key in ("node", "round", "terminal_state", "tool_calls_used", "token_usage")
            },
        })
        await self.core.trace({
            "trace_id": request.trace_id,
            "run_id": str(request.run_id),
            "task_id": str(lease.task.task_id),
            "event_key": "dynamic_graph.primary",
            "event_type": "LANGGRAPH_PRIMARY_COMPLETED",
            "stage": "COMPLETE",
            "status": "SUCCEEDED",
            "attributes": {
                "checkpoint_id": result.checkpoint_id,
                "node": control.get("node"),
                "round": control.get("round"),
                "terminal_state": control.get("terminal_state"),
                "tool_calls_used": control.get("tool_calls_used"),
                "token_usage": control.get("token_usage"),
            },
        })
        await self.core.checkpoint(
            str(lease.task.task_id), worker_id, "COMPLETE", GRAPH_VERSION,
            state.model_dump(mode="json", exclude={"request": {"callback_url", "callback_token", "callback_required"}}),
            skill_id=state.skill.skill_id if state.skill else None,
            skill_version=state.skill.version if state.skill else None,
            manifest_sha256=state.skill.manifest_sha256 if state.skill else None,
            fencing_token=lease.task.fencing_token,
        )
        await self.core.complete(str(lease.task.task_id), worker_id, lease.task.fencing_token)

    async def close(self) -> None:
        """关闭 LangGraph SQLite Checkpointer，避免进程退出时泄漏连接。"""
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
