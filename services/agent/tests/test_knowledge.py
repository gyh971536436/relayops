"""阶段 5 知识导入、混合检索、权限过滤和降级契约测试。"""

from app.knowledge import (
    InMemoryKnowledgeRepository,
    KnowledgeBackendUnavailable,
    KnowledgeDocument,
    KnowledgeSearchRequest,
    _search_sql,
    chunk_document,
)
from app.models import IncidentContext
from app.tools import RunbookSearch
from uuid import uuid4


def document(**overrides):
    value = {
        "tenant_id": "default", "document_id": "rb-release", "version": "v1",
        "source_type": "RUNBOOK", "service_name": "order-service", "environment": "staging",
        "incident_type": "release_regression", "title": "Release rollback",
        "content": "v42 rollout caused 5xx errors; rollback to v41 and verify error rate.",
        "verified": True,
    }
    value.update(overrides)
    return KnowledgeDocument.model_validate(value)


async def test_document_chunking_and_import_are_idempotent() -> None:
    repository = InMemoryKnowledgeRepository()
    first = await repository.upsert_document(document())
    second = await repository.upsert_document(document())
    assert [item.chunk_id for item in first] == [item.chunk_id for item in second]
    assert len(repository.chunks) == len(first)
    assert chunk_document(document())[0].content_hash == first[0].content_hash


async def test_hybrid_search_filters_tenant_service_environment_and_verified_before_ranking() -> None:
    repository = InMemoryKnowledgeRepository([
        document(),
        document(document_id="private", tenant_id="other", content="v42 rollout rollback secret"),
        document(document_id="unverified", verified=False, content="v42 rollout rollback"),
        document(document_id="production", environment="production", content="v42 rollout rollback"),
    ])
    results = await repository.search(KnowledgeSearchRequest(
        tenant_id="default", service_name="order-service", environment="staging",
        incident_type="release_regression", query="v42 5xx rollback", limit=5,
    ))
    assert [item.document_id for item in results] == ["rb-release"]
    assert results[0].score_breakdown.lexical > 0
    assert results[0].content_hash


async def test_no_permission_or_no_match_returns_empty_instead_of_fabricating() -> None:
    repository = InMemoryKnowledgeRepository([document()])
    denied = await repository.search(KnowledgeSearchRequest(
        tenant_id="other", service_name="order-service", environment="staging", query="rollback",
    ))
    missing = await repository.search(KnowledgeSearchRequest(
        tenant_id="default", service_name="order-service", environment="staging", query="kubernetes certificate",
    ))
    assert denied == []
    assert missing == []


async def test_runbook_search_converts_chunk_to_citable_evidence() -> None:
    repository = InMemoryKnowledgeRepository([document()])
    search = RunbookSearch(repository=repository)
    evidence = await search.search(IncidentContext(
        incident_id=uuid4(), room_id=uuid4(), title="release regression", severity="SEV2",
        service_name="order-service", environment="staging", fault_type="release_regression",
    ), "v42 rollout 5xx rollback")
    assert evidence
    assert evidence[0].attributes["document_id"] == "rb-release"
    assert evidence[0].attributes["chunk_id"]
    assert evidence[0].attributes["content_hash"]


async def test_runbook_search_falls_back_when_vector_backend_is_unavailable() -> None:
    class BrokenRepository:
        async def search(self, request):
            raise KnowledgeBackendUnavailable("pgvector is unavailable")

    search = RunbookSearch(repository=BrokenRepository())
    evidence = await search.search(IncidentContext(
        incident_id=uuid4(), room_id=uuid4(), title="release regression", severity="SEV2",
        service_name="order-service", environment="staging", fault_type="release_regression",
    ), "order service rollback")
    assert evidence


def test_postgres_search_places_scope_filter_before_vector_rank() -> None:
    sql, params = _search_sql(KnowledgeSearchRequest(
        tenant_id="tenant-a", service_name="order-service", environment="staging", query="v42 rollback",
    ), vector=True)
    assert sql.index("WHERE") < sql.index("d.tenant_id=%(tenant_id)s")
    assert sql.index("d.tenant_id=%(tenant_id)s") < sql.index("ORDER BY")
    assert "d.service_name=%(service_name)s" in sql
    assert "d.environment=%(environment)s" in sql
    assert params["tenant_id"] == "tenant-a"
