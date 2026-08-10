from __future__ import annotations

import hashlib
import math
import re
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Protocol

import httpx

from .models import Evidence, IncidentContext
from .governance import GovernedTools, ToolSpec


class ObservabilitySource(Protocol):
    async def metrics(self, incident: IncidentContext) -> list[Evidence]: ...
    async def logs(self, incident: IncidentContext) -> list[Evidence]: ...
    async def deployments(self, incident: IncidentContext) -> list[Evidence]: ...


class HTTPObservabilitySource:
    def __init__(self, base_url: str, timeout: float = 4.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.client = httpx.AsyncClient(
            timeout=httpx.Timeout(timeout),
            limits=httpx.Limits(max_connections=50, max_keepalive_connections=20, keepalive_expiry=30.0),
        )

    async def _get(self, path: str, incident: IncidentContext) -> list[Evidence]:
        response = await self.client.get(f"{self.base_url}{path}", params={"service": incident.service_name})
        response.raise_for_status()
        return [Evidence.model_validate(item) for item in response.json()["data"]]

    async def close(self) -> None:
        await self.client.aclose()

    async def metrics(self, incident: IncidentContext) -> list[Evidence]:
        return await self._get("/api/observability/metrics", incident)

    async def logs(self, incident: IncidentContext) -> list[Evidence]:
        return await self._get("/api/observability/logs", incident)

    async def deployments(self, incident: IncidentContext) -> list[Evidence]:
        return await self._get("/api/observability/deployments", incident)


class FixtureObservabilitySource:
    """Deterministic evidence for tests and offline interview demos."""

    async def metrics(self, incident: IncidentContext) -> list[Evidence]:
        return [Evidence(
            evidence_id="metric:error-rate-v42", source_type="METRIC", source="demo-prometheus",
            title="5xx error rate regression", content="5xx rate rose from 0.4% to 34.7% within 90 seconds of v42 rollout.",
            attributes={"before": 0.004, "after": 0.347, "p95_ms": 1840, "version": "v42"},
        )]

    async def logs(self, incident: IncidentContext) -> list[Evidence]:
        return [Evidence(
            evidence_id="log:nil-currency-v42", source_type="LOG", source="demo-loki",
            title="Dominant checkout exception", content="82% of failures contain 'currency resolver: unsupported region code' on version v42.",
            attributes={"error_count": 428, "share": 0.82, "version": "v42", "region": "SG"},
        )]

    async def deployments(self, incident: IncidentContext) -> list[Evidence]:
        return [Evidence(
            evidence_id="deploy:v42", source_type="DEPLOYMENT", source="demo-deployments",
            title="Recent order-service rollout", content="v42 reached 100% traffic two minutes before the alert; v41 was healthy.",
            attributes={"from_version": "v41", "to_version": "v42", "change": "currency normalization refactor"},
        )]


@dataclass(frozen=True)
class Runbook:
    doc_id: str
    title: str
    service: str
    environment: str
    content: str


RUNBOOKS = [
    Runbook("rb-order-rollback", "Order service release regression", "order-service", "staging", "When 5xx begins immediately after a rollout, compare version labels and dominant errors. If one version is isolated, roll traffic back to the last healthy version, then verify error rate for five minutes."),
    Runbook("rb-order-region", "Unsupported checkout region", "order-service", "staging", "For unsupported region or currency errors, validate region normalization and configuration. A recent normalization change should be rolled back before changing shared regional data."),
    Runbook("rb-db-pool", "Database pool saturation", "order-service", "production", "Check connection wait time, active sessions and slow queries. Do not roll back a release unless the saturation aligns with a version change."),
]


def _tokens(value: str) -> list[str]:
    return re.findall(r"[a-z0-9]+", value.lower())


def _vector(value: str, dimensions: int = 64) -> list[float]:
    result = [0.0] * dimensions
    for token in _tokens(value):
        digest = hashlib.sha256(token.encode()).digest()
        index = int.from_bytes(digest[:4], "big") % dimensions
        result[index] += 1.0
    norm = math.sqrt(sum(item * item for item in result)) or 1.0
    return [item / norm for item in result]


def _cosine(left: list[float], right: list[float]) -> float:
    return sum(a * b for a, b in zip(left, right, strict=True))


class RunbookSearch:
    """Offline hybrid retrieval: lexical overlap + deterministic hashed vectors."""

    def __init__(self, documents: list[Runbook] | None = None) -> None:
        self.documents = documents or RUNBOOKS

    async def search(self, incident: IncidentContext, query: str, limit: int = 2) -> list[Evidence]:
        query_terms = Counter(_tokens(query))
        query_vector = _vector(query)
        ranked: list[tuple[float, Runbook]] = []
        for doc in self.documents:
            if doc.service != incident.service_name:
                continue
            doc_terms = Counter(_tokens(doc.title + " " + doc.content))
            lexical = sum(min(count, doc_terms[token]) for token, count in query_terms.items()) / max(1, sum(query_terms.values()))
            semantic = _cosine(query_vector, _vector(doc.title + " " + doc.content))
            environment_boost = 0.1 if doc.environment == incident.environment else 0.0
            ranked.append((0.55 * lexical + 0.35 * semantic + environment_boost, doc))
        ranked.sort(key=lambda item: item[0], reverse=True)
        return [Evidence(
            evidence_id=f"runbook:{doc.doc_id}", source_type="RUNBOOK", source=f"runbook://{doc.doc_id}",
            title=doc.title, content=doc.content,
            observed_at=datetime.now(timezone.utc), attributes={"hybrid_score": round(score, 4), "service": doc.service},
        ) for score, doc in ranked[:limit]]


class ToolRegistry:
    def __init__(self, observability: ObservabilitySource, runbooks: RunbookSearch) -> None:
        self.observability = observability
        self.runbooks = runbooks

    async def query_metrics(self, incident: IncidentContext) -> list[Evidence]:
        return await self.observability.metrics(incident)

    async def query_logs(self, incident: IncidentContext) -> list[Evidence]:
        return await self.observability.logs(incident)

    async def query_deployments(self, incident: IncidentContext) -> list[Evidence]:
        return await self.observability.deployments(incident)

    async def search_runbooks(self, incident: IncidentContext, query: str) -> list[Evidence]:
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
    governed = GovernedTools()
    common = {"type": "object", "required": ["incident"], "properties": {"incident": INCIDENT_SCHEMA}, "additionalProperties": False}

    async def metrics(args: dict[str, Any]) -> list[Evidence]:
        return await registry.query_metrics(IncidentContext.model_validate(args["incident"]))

    async def logs(args: dict[str, Any]) -> list[Evidence]:
        return await registry.query_logs(IncidentContext.model_validate(args["incident"]))

    async def deployments(args: dict[str, Any]) -> list[Evidence]:
        return await registry.query_deployments(IncidentContext.model_validate(args["incident"]))

    async def runbooks(args: dict[str, Any]) -> list[Evidence]:
        return await registry.search_runbooks(IncidentContext.model_validate(args["incident"]), str(args["query"]))

    for name, description, handler in (
        ("query_metrics", "Query service metrics", metrics),
        ("query_logs", "Query structured service logs", logs),
        ("query_deployments", "Query recent deployment records", deployments),
    ):
        governed.register(ToolSpec(name=name, description=description, input_schema=common), handler)
    runbook_schema = {"type": "object", "required": ["incident", "query"],
        "properties": {"incident": INCIDENT_SCHEMA, "query": {"type": "string", "minLength": 1, "maxLength": 500}},
        "additionalProperties": False}
    governed.register(ToolSpec(name="search_runbooks", description="Search approved runbooks", input_schema=runbook_schema,
        max_output_bytes=16_384), runbooks)
    return governed
