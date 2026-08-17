"""Reasoner 适配器：确定性 Fixture 和可选模型调用。"""

from __future__ import annotations

import json
import hashlib
import time
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Protocol

from openai import AsyncOpenAI

from .models import Diagnosis, Evidence, IncidentContext, SpecialistAnalysis, StartRunRequest
from .telemetry import metrics


class Reasoner(Protocol):
    async def analyze(self, agent: str, incident: IncidentContext, evidence: list[Evidence], request: StartRunRequest | None = None) -> SpecialistAnalysis:
        """根据已采集证据生成 Specialist 分析，不得虚构工具未返回的观察。"""
        ...

    async def diagnose(self, incident: IncidentContext, evidence: list[Evidence], partial_agents: list[str], request: StartRunRequest | None = None) -> Diagnosis:
        """汇总证据生成有引用的根因诊断，建议只读且必须引用账本中的 evidence_id。"""
        ...


class DeterministicReasoner:
    """可复现的离线模式；不会生成工具输出之外的虚构证据。"""

    async def analyze(self, agent: str, incident: IncidentContext, evidence: list[Evidence], request: StartRunRequest | None = None) -> SpecialistAnalysis:
        """按故障类型返回确定性 Specialist 摘要，用于离线评测与本地演示。"""
        summaries = {
            "metrics": "错误率与延迟在 v42 发布后显著升高",
            "logs": "失败日志集中于区域货币归一化错误",
            "deploy": "异常窗口与 v42 全量发布高度重合",
            "change": "异常窗口与 v42 全量发布高度重合",
            "topology": "调用边显示下游依赖超时沿服务链传播",
            "runbook": "找到发布回归和区域错误处置 Runbook",
        }
        if incident.fault_type == "database_pool_saturation":
            summaries.update({"metrics": "连接池等待与请求延迟同步升高", "logs": "日志出现连接池耗尽和连接超时",
                "deploy": "检查连接池配置和发布变更", "runbook": "找到数据库连接池处置 Runbook"})
        elif incident.fault_type == "dependency_failure":
            summaries.update({"metrics": "下游调用错误率和延迟升高", "logs": "日志指向明确的下游依赖失败",
                "deploy": "本服务无同期发布可作为反证", "runbook": "找到依赖故障处置 Runbook"})
        return SpecialistAnalysis(summary=summaries[agent], confidence=0.9 if evidence else 0.2)

    async def diagnose(self, incident: IncidentContext, evidence: list[Evidence], partial_agents: list[str], request: StartRunRequest | None = None) -> Diagnosis:
        """按故障类型给出确定性根因与只读建议，引用全部已有 evidence_id。"""
        if incident.fault_type == "database_pool_saturation":
            return Diagnosis(summary="连接池等待和超时证据支持数据库连接池耗尽。",
                root_cause_hypothesis="database_pool_saturation", confidence=0.9 if len(evidence) >= 2 else 0.4,
                evidence_ids=[item.evidence_id for item in evidence],
                recommended_action="核对连接池上限、慢查询和流量变化，证据充分前不回滚。",
                limitations=[f"未完成的调查分支: {', '.join(partial_agents)}"] if partial_agents else [])
        if incident.fault_type == "dependency_failure":
            return Diagnosis(summary="错误和延迟集中于下游依赖，本服务发布不是主要解释。",
                root_cause_hypothesis="dependency_failure", confidence=0.9 if len(evidence) >= 2 else 0.4,
                evidence_ids=[item.evidence_id for item in evidence],
                recommended_action="联系依赖方并启用既有降级策略，不执行本服务回滚。",
                limitations=[f"未完成的调查分支: {', '.join(partial_agents)}"] if partial_agents else [])
        return Diagnosis(
            summary="order-service 的 v42 发布引入区域货币归一化回归，导致 SG 请求大量返回 5xx。",
            root_cause_hypothesis="v42 的 currency normalization refactor 无法识别部分 SG region code。",
            # 阶段 3 的 Supervisor 省略可选 Runbook 后，metric/log/deployment 三类
            # 必需证据仍足以维持原有诊断语义和审批门禁。
            confidence=0.94 if len(evidence) >= 3 and not partial_agents else 0.72,
            evidence_ids=[item.evidence_id for item in evidence],
            recommended_action="建议回滚至 v41；Phase 3 只生成建议，不执行任何写操作。",
            limitations=[f"未完成的调查分支: {', '.join(partial_agents)}"] if partial_agents else [],
        )


class OpenAIReasoner:
    """可选真实模型模式，使用 Responses API 输出结构化 Pydantic 结果。"""

    def __init__(self, model: str, client: AsyncOpenAI | None = None, audit_sink: Callable[[dict[str, Any]], Awaitable[None]] | None = None) -> None:
        """绑定 OpenAI Responses API 与可选审计 Sink，用于真实模型诊断模式。"""
        if not model:
            raise ValueError("OPENAI_MODEL is required in openai mode")
        self.model = model
        self.client = client or AsyncOpenAI()
        self.audit_sink = audit_sink

    async def analyze(self, agent: str, incident: IncidentContext, evidence: list[Evidence], request: StartRunRequest | None = None) -> SpecialistAnalysis:
        """调用模型分析单路证据，并审计请求/响应哈希与 Token 用量。"""
        started=datetime.now(timezone.utc);clock=time.monotonic();input_value=json.dumps({"incident":incident.model_dump(mode="json"),"evidence":[item.model_dump(mode="json") for item in evidence]})
        response = await self.client.responses.parse(
            model=self.model,
            instructions=f"You are the RelayOps {agent} specialist. Analyze only supplied evidence. Do not invent observations. State uncertainty.",
            input=input_value,
            text_format=SpecialistAnalysis,
        )
        if response.output_parsed is None:
            raise RuntimeError("model refused or returned no specialist analysis")
        await self._audit(request,f"analyze.{agent}",agent,input_value,response.output_parsed.model_dump_json(),response,started,clock)
        return response.output_parsed

    async def diagnose(self, incident: IncidentContext, evidence: list[Evidence], partial_agents: list[str], request: StartRunRequest | None = None) -> Diagnosis:
        """调用模型生成诊断，并拒绝引用未提供的 evidence_id。"""
        started=datetime.now(timezone.utc);clock=time.monotonic();input_value=json.dumps({"incident":incident.model_dump(mode="json"),"evidence":[item.model_dump(mode="json") for item in evidence],"partial_agents":partial_agents})
        response = await self.client.responses.parse(
            model=self.model,
            instructions="You are the RelayOps coordinator. Use only supplied evidence IDs. Recommendations are read-only proposals; never claim an action was executed.",
            input=input_value,
            text_format=Diagnosis,
        )
        if response.output_parsed is None:
            raise RuntimeError("model refused or returned no diagnosis")
        allowed = {item.evidence_id for item in evidence}
        if not set(response.output_parsed.evidence_ids).issubset(allowed):
            raise RuntimeError("model cited evidence outside the supplied set")
        await self._audit(request,"diagnose","coordinator",input_value,response.output_parsed.model_dump_json(),response,started,clock)
        return response.output_parsed

    async def _audit(self,request:StartRunRequest|None,call_key:str,agent:str,input_value:str,output_value:str,response:Any,started:datetime,clock:float)->None:
        """把模型调用哈希与用量写入 Core，不保存 Prompt 原文。"""
        if self.audit_sink is None or request is None or request.task_id is None:return
        usage=getattr(response,"usage",None)
        input_tokens = getattr(usage,"input_tokens",0) if usage else 0
        output_tokens = getattr(usage,"output_tokens",0) if usage else 0
        latency_ms = int((time.monotonic()-clock)*1000)
        metrics.inc("model_call", "SUCCEEDED")
        metrics.observe("model_duration_ms", latency_ms, call_key.split('.')[0])
        metrics.observe("model_input_tokens", input_tokens, call_key.split('.')[0])
        metrics.observe("model_output_tokens", output_tokens, call_key.split('.')[0])
        await self.audit_sink({"trace_id":request.trace_id,"run_id":str(request.run_id),"call_key":call_key,"stage":call_key.split('.')[0],"agent_name":agent,"model":self.model,"prompt_version":"v1","request_sha256":hashlib.sha256(input_value.encode()).hexdigest(),"response_sha256":hashlib.sha256(output_value.encode()).hexdigest(),"input_tokens":input_tokens,"output_tokens":output_tokens,"latency_ms":latency_ms,"status":"SUCCEEDED","started_at":started.isoformat(),"finished_at":datetime.now(timezone.utc).isoformat()})
