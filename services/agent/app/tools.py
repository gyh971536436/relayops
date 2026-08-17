"""只读可观测性工具和轻量混合 Runbook 检索器。"""

from __future__ import annotations

import hashlib
import math
import re
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Protocol

import httpx

from .models import Evidence, IncidentContext, TopologyEdge
from .governance import GovernedTools, ToolSpec
from .knowledge import (
    KnowledgeBackendUnavailable,
    KnowledgeDocument,
    KnowledgeRepository,
    KnowledgeSearchRequest,
    RetrievalWeights,
)


class ObservabilitySource(Protocol):
    async def metrics(self, incident: IncidentContext) -> list[Evidence]:
        """拉取服务指标证据，供 Metrics Specialist 判断错误率与延迟回归。"""
        ...

    async def logs(self, incident: IncidentContext) -> list[Evidence]:
        """拉取结构化日志证据，供 Logs Specialist 定位主导错误。"""
        ...

    async def deployments(self, incident: IncidentContext) -> list[Evidence]:
        """拉取近期发布记录，供 Deploy Specialist 对齐事故时间窗。"""
        ...

    async def topology(self, incident: IncidentContext) -> list[Evidence]:
        """查询服务依赖和调用边，供 Topology Specialist 判断故障传播方向。"""
        ...


class HTTPObservabilitySource:
    def __init__(self, base_url: str, timeout: float = 4.0) -> None:
        """连接 Demo 可观测性 HTTP 源，用于本地联调真实指标/日志/发布接口。"""
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.client = httpx.AsyncClient(
            timeout=httpx.Timeout(timeout),
            limits=httpx.Limits(max_connections=50, max_keepalive_connections=20, keepalive_expiry=30.0),
        )

    async def _get(self, path: str, incident: IncidentContext) -> list[Evidence]:
        """按服务名查询可观测性接口，并把响应校验为 Evidence 契约。"""
        response = await self.client.get(f"{self.base_url}{path}", params={"service": incident.service_name})
        response.raise_for_status()
        return [Evidence.model_validate(item) for item in response.json()["data"]]

    async def close(self) -> None:
        """关闭 HTTP 连接池，供应用生命周期结束时回收。"""
        await self.client.aclose()

    async def metrics(self, incident: IncidentContext) -> list[Evidence]:
        """从 HTTP 源读取指标证据。"""
        return await self._get("/api/observability/metrics", incident)

    async def logs(self, incident: IncidentContext) -> list[Evidence]:
        """从 HTTP 源读取日志证据。"""
        return await self._get("/api/observability/logs", incident)

    async def deployments(self, incident: IncidentContext) -> list[Evidence]:
        """从 HTTP 源读取发布证据。"""
        return await self._get("/api/observability/deployments", incident)

    async def topology(self, incident: IncidentContext) -> list[Evidence]:
        """从 HTTP 源读取服务依赖和 Trace 调用边。"""
        return await self._get("/api/observability/topology", incident)


class FixtureObservabilitySource:
    """为测试和离线面试演示提供确定性证据。"""

    async def metrics(self, incident: IncidentContext) -> list[Evidence]:
        """返回 v42 发布后错误率飙升的确定性指标证据。"""
        return [Evidence(
            evidence_id="metric:error-rate-v42", source_type="METRIC", source="demo-prometheus",
            title="5xx error rate regression", content="5xx rate rose from 0.4% to 34.7% within 90 seconds of v42 rollout.",
            attributes={"before": 0.004, "after": 0.347, "p95_ms": 1840, "version": "v42"},
        )]

    async def logs(self, incident: IncidentContext) -> list[Evidence]:
        """返回货币归一化错误占主导的确定性日志证据。"""
        return [Evidence(
            evidence_id="log:nil-currency-v42", source_type="LOG", source="demo-loki",
            title="Dominant checkout exception", content="82% of failures contain 'currency resolver: unsupported region code' on version v42.",
            attributes={"error_count": 428, "share": 0.82, "version": "v42", "region": "SG"},
        )]

    async def deployments(self, incident: IncidentContext) -> list[Evidence]:
        """返回与告警窗口对齐的 v42 全量发布证据。"""
        return [Evidence(
            evidence_id="deploy:v42", source_type="DEPLOYMENT", source="demo-deployments",
            title="Recent order-service rollout", content="v42 reached 100% traffic two minutes before the alert; v41 was healthy.",
            attributes={"from_version": "v41", "to_version": "v42", "change": "currency normalization refactor"},
        )]

    async def topology(self, incident: IncidentContext) -> list[Evidence]:
        """返回可复现的拓扑传播 Fixture，支持级联、噪声和不完整场景。"""
        scenario = incident.labels.get("topology_case", "dependency")
        if scenario == "incomplete":
            return []
        edges = [TopologyEdge(
            source_service=incident.service_name,
            target_service="inventory-service",
            relation="calls",
            symptom="downstream timeout",
            latency_ms=2200,
            error_rate=0.71,
        )]
        if scenario == "cascade":
            edges.append(TopologyEdge(
                source_service="inventory-service",
                target_service="pricing-service",
                relation="calls",
                symptom="upstream timeout propagated",
                latency_ms=1800,
                error_rate=0.63,
            ))
        if scenario == "noise":
            edges.append(TopologyEdge(
                source_service="recommendation-service",
                target_service="ads-service",
                relation="calls",
                symptom="healthy background traffic",
                latency_ms=40,
                error_rate=0.001,
            ))
        return [Evidence(
            evidence_id=f"topology:{edge.source_service}->{edge.target_service}",
            source_type="TOPOLOGY",
            source="demo-topology",
            title=f"{edge.source_service} calls {edge.target_service}",
            content=f"{edge.source_service} -> {edge.target_service}: {edge.symptom}",
            observed_at=edge.observed_at,
            attributes={
                "source_service": edge.source_service,
                "target_service": edge.target_service,
                "relation": edge.relation,
                "latency_ms": edge.latency_ms,
                "error_rate": edge.error_rate,
                "claim_key": f"dependency:{edge.target_service}",
                "claim_value": edge.symptom,
            },
        ) for edge in edges]


@dataclass(frozen=True)
class Runbook:
    doc_id: str
    title: str
    service: str
    environment: str
    content: str
    tenant_id: str = "default"
    version: str = "v1"
    source_type: str = "RUNBOOK"
    verified: bool = True


RUNBOOKS = [
    Runbook("rb-order-rollback", "Order service release regression", "order-service", "staging", "When 5xx begins immediately after a rollout, compare version labels and dominant errors. If one version is isolated, roll traffic back to the last healthy version, then verify error rate for five minutes."),
    Runbook("rb-order-region", "Unsupported checkout region", "order-service", "staging", "For unsupported region or currency errors, validate region normalization and configuration. A recent normalization change should be rolled back before changing shared regional data."),
    Runbook("rb-db-pool", "Database pool saturation", "order-service", "production", "Check connection wait time, active sessions and slow queries. Do not roll back a release unless the saturation aligns with a version change."),
]


def _tokens(value: str) -> list[str]:
    """把文本拆成小写词元，供 Runbook 词法检索使用。"""
    return re.findall(r"[a-z0-9]+", value.lower())


def _vector(value: str, dimensions: int = 64) -> list[float]:
    """用确定性哈希把词元映射成单位向量，避免依赖外部 Embedding。"""
    result = [0.0] * dimensions
    for token in _tokens(value):
        digest = hashlib.sha256(token.encode()).digest()
        index = int.from_bytes(digest[:4], "big") % dimensions
        result[index] += 1.0
    norm = math.sqrt(sum(item * item for item in result)) or 1.0
    return [item / norm for item in result]


def _cosine(left: list[float], right: list[float]) -> float:
    """计算两个哈希向量的余弦相似度，作为 Runbook 语义分。"""
    return sum(a * b for a, b in zip(left, right, strict=True))


class RunbookSearch:
    """Runbook 检索门面：优先 PostgreSQL Hybrid，失败时回退到本地已审核知识。"""

    def __init__(
        self,
        documents: list[Runbook] | None = None,
        *,
        repository: KnowledgeRepository | None = None,
        weights: RetrievalWeights | None = None,
    ) -> None:
        """加载内置知识或注入 PostgreSQL Repository，保持离线演示不依赖数据库。"""
        self.documents = documents or RUNBOOKS
        self.repository = repository
        self.weights = weights or RetrievalWeights()

    async def search(self, incident: IncidentContext, query: str, limit: int = 2) -> list[Evidence]:
        """按权限和元数据过滤后做混合排序；向量后端不可用时降级为本地词法检索。"""
        if self.repository is not None:
            try:
                results = await self.repository.search(KnowledgeSearchRequest(
                    tenant_id=incident.tenant_id,
                    service_name=incident.service_name,
                    environment=incident.environment,
                    query=query,
                    incident_type=incident.fault_type,
                    verified_only=True,
                    limit=limit,
                    weights=self.weights,
                ))
                return [Evidence(
                    evidence_id=f"runbook:{item.chunk_id}",
                    source_type="RUNBOOK",
                    source=item.source_uri or f"knowledge://{item.document_id}/{item.version}/{item.chunk_id}",
                    title=item.title,
                    content=item.content,
                    observed_at=item.updated_at,
                    attributes={
                        "document_id": item.document_id,
                        "chunk_id": item.chunk_id,
                        "version": item.version,
                        "content_hash": item.content_hash,
                        "source_type": item.source_type,
                        "service": item.service_name,
                        "environment": item.environment,
                        "verified": item.verified,
                        "score": item.score,
                        "score_breakdown": item.score_breakdown.model_dump(mode="json"),
                        "citation_text": item.content[:512],
                        "claim_key": f"runbook:{item.chunk_id}",
                        "claim_value": item.content[:512],
                    },
                ) for item in results]
            except KnowledgeBackendUnavailable:
                # 知识库不可用不能阻塞调查；本地内容仍必须经过相同服务/环境/verified 过滤。
                pass
        query_terms = Counter(_tokens(query))
        query_vector = _vector(query)
        ranked: list[tuple[float, float, float, float, Runbook]] = []
        for doc in self.documents:
            if doc.tenant_id != incident.tenant_id or doc.service != incident.service_name or doc.environment != incident.environment or not doc.verified:
                continue
            doc_terms = Counter(_tokens(doc.title + " " + doc.content))
            lexical = sum(min(count, doc_terms[token]) for token, count in query_terms.items()) / max(1, sum(query_terms.values()))
            semantic = _cosine(query_vector, _vector(doc.title + " " + doc.content))
            environment_boost = 0.1 if doc.environment == incident.environment else 0.0
            total = (self.weights.lexical * lexical + self.weights.vector * semantic
                     + self.weights.metadata * environment_boost + self.weights.verified
                     + self.weights.recency * 1.0)
            ranked.append((total, lexical, semantic, environment_boost, doc))
        ranked.sort(key=lambda item: item[0], reverse=True)
        return [Evidence(
            evidence_id=f"runbook:{doc.doc_id}:{doc.version}", source_type="RUNBOOK", source=f"runbook://{doc.doc_id}/{doc.version}",
            title=doc.title, content=doc.content,
            observed_at=datetime.now(timezone.utc), attributes={
                "document_id": doc.doc_id, "chunk_id": f"{doc.doc_id}:{doc.version}:0",
                "version": doc.version, "content_hash": hashlib.sha256(doc.content.encode()).hexdigest(),
                "source_type": doc.source_type, "hybrid_score": round(score, 4),
                "score_breakdown": {"lexical": round(lexical, 4), "vector": round(semantic, 4),
                                    "metadata": round(environment_boost, 4), "verified": 1.0, "recency": 1.0,
                                    "total": round(score, 4)},
                "service": doc.service, "environment": doc.environment, "verified": doc.verified,
                "citation_text": doc.content[:512], "claim_key": f"runbook:{doc.doc_id}:{doc.version}",
                "claim_value": doc.content[:512],
            },
        ) for score, lexical, semantic, environment_boost, doc in ranked[:limit]]

    async def ingest(self, document: KnowledgeDocument) -> None:
        """通过 Repository 幂等导入文档；本地 Fixture 不接受隐式写入。"""
        if self.repository is None:
            raise KnowledgeBackendUnavailable("runbook repository is not configured")
        await self.repository.upsert_document(document)


class ToolRegistry:
    def __init__(self, observability: ObservabilitySource, runbooks: RunbookSearch) -> None:
        """把可观测性源与 Runbook 检索器组成内部只读工具注册表。"""
        self.observability = observability
        self.runbooks = runbooks

    async def query_metrics(self, incident: IncidentContext) -> list[Evidence]:
        """查询事故服务的指标证据。"""
        return await self.observability.metrics(incident)

    async def query_logs(self, incident: IncidentContext) -> list[Evidence]:
        """查询事故服务的日志证据。"""
        return await self.observability.logs(incident)

    async def query_deployments(self, incident: IncidentContext) -> list[Evidence]:
        """查询事故服务的发布证据。"""
        return await self.observability.deployments(incident)

    async def query_topology(self, incident: IncidentContext) -> list[Evidence]:
        """查询事故服务的依赖调用边。"""
        return await self.observability.topology(incident)

    async def search_runbooks(self, incident: IncidentContext, query: str) -> list[Evidence]:
        """按事故上下文检索已批准的 Runbook。"""
        return await self.runbooks.search(incident, query)


INCIDENT_SCHEMA = {
    "type": "object",
    "required": ["incident_id", "room_id", "title", "severity", "service_name", "environment"],
    "properties": {
        "incident_id": {"type": "string"}, "room_id": {"type": "string"},
        "title": {"type": "string"}, "severity": {"type": "string"},
        "service_name": {"type": "string"}, "environment": {"type": "string"},
        "current_version": {"type": ["string", "null"]}, "labels": {"type": "object"},
        "fault_type": {"type": ["string", "null"]}
    },
    "additionalProperties": True
}


def build_governed_tools(registry: ToolRegistry) -> GovernedTools:
    """把内部工具包装成带 Schema 与 Allow-list 的 GovernedTools，供 Harness 调用。"""
    governed = GovernedTools()
    common = {"type": "object", "required": ["incident"], "properties": {"incident": INCIDENT_SCHEMA}, "additionalProperties": False}

    async def metrics(args: dict[str, Any]) -> list[Evidence]:
        """治理层入口：从参数中解析事故上下文并查询指标。"""
        return await registry.query_metrics(IncidentContext.model_validate(args["incident"]))

    async def logs(args: dict[str, Any]) -> list[Evidence]:
        """治理层入口：从参数中解析事故上下文并查询日志。"""
        return await registry.query_logs(IncidentContext.model_validate(args["incident"]))

    async def deployments(args: dict[str, Any]) -> list[Evidence]:
        """治理层入口：从参数中解析事故上下文并查询发布记录。"""
        return await registry.query_deployments(IncidentContext.model_validate(args["incident"]))

    async def topology(args: dict[str, Any]) -> list[Evidence]:
        """治理层入口：从参数中解析事故上下文并查询拓扑调用边。"""
        return await registry.query_topology(IncidentContext.model_validate(args["incident"]))

    async def runbooks(args: dict[str, Any]) -> list[Evidence]:
        """治理层入口：按事故与查询词检索 Runbook。"""
        return await registry.search_runbooks(IncidentContext.model_validate(args["incident"]), str(args["query"]))

    for name, description, handler in (
        ("query_metrics", "Query service metrics", metrics),
        ("query_logs", "Query structured service logs", logs),
        ("query_deployments", "Query recent deployment records", deployments),
        ("query_topology", "Query service dependency edges", topology),
    ):
        governed.register(ToolSpec(name=name, description=description, input_schema=common), handler)
    runbook_schema = {"type": "object", "required": ["incident", "query"],
        "properties": {"incident": INCIDENT_SCHEMA, "query": {"type": "string", "minLength": 1, "maxLength": 500}},
        "additionalProperties": False}
    governed.register(ToolSpec(name="search_runbooks", description="Search approved runbooks", input_schema=runbook_schema,
        max_output_bytes=16_384), runbooks)
    return governed
