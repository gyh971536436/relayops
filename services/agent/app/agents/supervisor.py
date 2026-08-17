"""Supervisor：按 Skill Manifest 路由专家，并行调度受限 Specialist 子图。"""

from __future__ import annotations

import asyncio
import hashlib
import os
from datetime import datetime, timedelta, timezone
from typing import Any

from ..governance import InvocationContext
from ..harness import AgentHarness, HarnessEvent
from ..models import RunStatus, SpecialistRequest, SpecialistResult, StartRunRequest, SupervisorPlan
from ..reasoner import Reasoner
from ..skills import SkillManifest
from .base import ReadOnlySpecialist
from .change import ChangeSpecialist
from .logs import LogsSpecialist
from .metrics import MetricsSpecialist
from .runbook import RunbookSpecialist
from .topology import TopologySpecialist


class Supervisor:
    """只做路由和预算编排，不拥有工具权限，也不拼接最终诊断。"""

    ORDER = ("metrics", "logs", "change", "topology", "runbook")

    def __init__(self, specialists: dict[str, ReadOnlySpecialist] | None = None) -> None:
        """注册固定专家集合，实际工具权限仍由 Skill Manifest 决定。"""
        self.specialists = specialists or {
            "metrics": MetricsSpecialist(),
            "logs": LogsSpecialist(),
            "change": ChangeSpecialist(),
            "topology": TopologySpecialist(),
            "runbook": RunbookSpecialist(),
        }

    def plan(self, request: StartRunRequest, manifest: SkillManifest) -> SupervisorPlan:
        """根据故障类型选择最小必要专家，避免默认全量调用。"""
        if manifest.id == "release_regression":
            # 仅凭标题命中的旧接口保留 Runbook；明确 fault_type 时走最小三专家路径。
            preferred = ("metrics", "logs", "change") if request.incident.fault_type else (
                "metrics", "logs", "change", "runbook"
            )
        elif manifest.id == "database_pool_saturation":
            preferred = ("metrics", "logs", "runbook")
        elif manifest.id == "dependency_failure":
            preferred = ("metrics", "logs", "topology")
        else:
            # 通用调查保留历史四路覆盖；有明确 Skill 时才做最小专家路由。
            preferred = ("metrics", "logs", "change", "runbook")
        selected = [
            name for name in self.ORDER
            if name in preferred and self.specialists[name].spec.tool_name in manifest.allowed_tools
        ]
        # 不能让路由结果超过一次调查的工具预算；每个专家在本阶段只执行一个工具。
        selected = selected[: min(len(selected), request.limits.max_tool_calls, manifest.max_tool_calls)]
        tools = {name: self.specialists[name].spec.tool_name for name in selected}
        raw_id = f"{request.run_id}:{manifest.id}:{','.join(selected)}"
        plan_id = hashlib.sha256(raw_id.encode()).hexdigest()[:24]
        rationale = f"{manifest.id} routed to {', '.join(selected)}; optional experts are skipped"
        return SupervisorPlan(
            plan_id=plan_id,
            skill_id=manifest.id,
            skill_version=manifest.version,
            hypotheses=[manifest.id],
            selected_specialists=selected,
            specialist_tools=tools,
            required_evidence_types=manifest.required_evidence_types,
            completion_conditions=manifest.stop_conditions,
            rationale=rationale,
            # 动态图最多三轮；普通四阶段图只会执行第一轮，因此不会隐式开启重规划。
            max_rounds=3,
            max_tool_calls=min(request.limits.max_tool_calls, manifest.max_tool_calls),
        )

    @staticmethod
    def apply_degradation(plan: SupervisorPlan, request: StartRunRequest) -> SupervisorPlan:
        """在降级模式下裁剪非核心专家，保持原有 Critical/Degraded 语义。"""
        selected = list(plan.selected_specialists)
        if request.degradation_level == "DEGRADED":
            selected = [name for name in selected if name not in {"runbook", "topology"}]
        elif request.degradation_level == "CRITICAL":
            selected = [name for name in selected if name in {"metrics", "logs"}]
        return plan.model_copy(update={
            "selected_specialists": selected,
            "specialist_tools": {name: plan.specialist_tools[name] for name in selected},
        })

    async def execute(
        self,
        plan: SupervisorPlan,
        request: StartRunRequest,
        *,
        harness: AgentHarness,
        context: InvocationContext,
        reasoner: Reasoner,
        cancel_event: asyncio.Event | None = None,
        parent_deadline_at: datetime | None = None,
        after_tool_call: Any | None = None,
    ) -> list[SpecialistResult]:
        """并行执行专家，结果按计划顺序返回，单个失败只影响自身。"""
        now = datetime.now(timezone.utc)
        deadline = now + timedelta(seconds=request.limits.deadline_seconds)
        if parent_deadline_at is not None:
            parent = parent_deadline_at if parent_deadline_at.tzinfo else parent_deadline_at.replace(tzinfo=timezone.utc)
            deadline = min(deadline, parent)
        per_agent_tokens = max(0, min(context.token_budget, request.limits.token_budget) // max(1, len(plan.selected_specialists)))
        semaphore = asyncio.Semaphore(max(1, int(os.getenv("AGENT_SPECIALIST_CONCURRENCY", "4"))))
        results: list[SpecialistResult | None] = [None] * len(plan.selected_specialists)

        async def run_one(index: int, name: str) -> None:
            async with semaphore:
                agent = self.specialists[name]
                specialist_request = SpecialistRequest(
                    run_id=request.run_id,
                    incident=request.incident,
                    hypothesis_ids=plan.hypotheses,
                    evidence_requirements=[agent.spec.evidence_type],
                    allowed_tools=[agent.spec.tool_name],
                    deadline_at=deadline,
                    tool_budget=1,
                    token_budget=per_agent_tokens,
                    trace_id=request.trace_id,
                    trace_context={"trace_id": request.trace_id or str(request.run_id).replace("-", "")},
                )
                results[index] = await agent.run(
                    specialist_request,
                    root_request=request,
                    harness=harness,
                    context=context,
                    reasoner=reasoner,
                    cancel_event=cancel_event,
                    after_tool_call=after_tool_call,
                )

        async with asyncio.TaskGroup() as group:
            for index, name in enumerate(plan.selected_specialists):
                group.create_task(run_one(index, name))
        return [item for item in results if item is not None]
