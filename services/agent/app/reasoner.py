from __future__ import annotations

import json
from typing import Protocol

from openai import AsyncOpenAI

from .models import Diagnosis, Evidence, IncidentContext, SpecialistAnalysis


class Reasoner(Protocol):
    async def analyze(self, agent: str, incident: IncidentContext, evidence: list[Evidence]) -> SpecialistAnalysis: ...
    async def diagnose(self, incident: IncidentContext, evidence: list[Evidence], partial_agents: list[str]) -> Diagnosis: ...


class DeterministicReasoner:
    """Reproducible offline mode; it never invents evidence outside tool output."""

    async def analyze(self, agent: str, incident: IncidentContext, evidence: list[Evidence]) -> SpecialistAnalysis:
        summaries = {
            "metrics": "错误率与延迟在 v42 发布后显著升高",
            "logs": "失败日志集中于区域货币归一化错误",
            "deploy": "异常窗口与 v42 全量发布高度重合",
            "runbook": "找到发布回归和区域错误处置 Runbook",
        }
        return SpecialistAnalysis(summary=summaries[agent], confidence=0.9 if evidence else 0.2)

    async def diagnose(self, incident: IncidentContext, evidence: list[Evidence], partial_agents: list[str]) -> Diagnosis:
        return Diagnosis(
            summary="order-service 的 v42 发布引入区域货币归一化回归，导致 SG 请求大量返回 5xx。",
            root_cause_hypothesis="v42 的 currency normalization refactor 无法识别部分 SG region code。",
            confidence=0.94 if len(evidence) >= 4 and not partial_agents else 0.72,
            evidence_ids=[item.evidence_id for item in evidence],
            recommended_action="建议回滚至 v41；Phase 3 只生成建议，不执行任何写操作。",
            limitations=[f"未完成的调查分支: {', '.join(partial_agents)}"] if partial_agents else [],
        )


class OpenAIReasoner:
    """Optional real-model mode using Responses API structured Pydantic output."""

    def __init__(self, model: str, client: AsyncOpenAI | None = None) -> None:
        if not model:
            raise ValueError("OPENAI_MODEL is required in openai mode")
        self.model = model
        self.client = client or AsyncOpenAI()

    async def analyze(self, agent: str, incident: IncidentContext, evidence: list[Evidence]) -> SpecialistAnalysis:
        response = await self.client.responses.parse(
            model=self.model,
            instructions=f"You are the RelayOps {agent} specialist. Analyze only supplied evidence. Do not invent observations. State uncertainty.",
            input=json.dumps({"incident": incident.model_dump(mode="json"), "evidence": [item.model_dump(mode="json") for item in evidence]}),
            text_format=SpecialistAnalysis,
        )
        if response.output_parsed is None:
            raise RuntimeError("model refused or returned no specialist analysis")
        return response.output_parsed

    async def diagnose(self, incident: IncidentContext, evidence: list[Evidence], partial_agents: list[str]) -> Diagnosis:
        response = await self.client.responses.parse(
            model=self.model,
            instructions="You are the RelayOps coordinator. Use only supplied evidence IDs. Recommendations are read-only proposals; never claim an action was executed.",
            input=json.dumps({"incident": incident.model_dump(mode="json"), "evidence": [item.model_dump(mode="json") for item in evidence], "partial_agents": partial_agents}),
            text_format=Diagnosis,
        )
        if response.output_parsed is None:
            raise RuntimeError("model refused or returned no diagnosis")
        allowed = {item.evidence_id for item in evidence}
        if not set(response.output_parsed.evidence_ids).issubset(allowed):
            raise RuntimeError("model cited evidence outside the supplied set")
        return response.output_parsed
