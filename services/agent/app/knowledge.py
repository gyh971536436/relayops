"""Runbook/历史事故知识库模型、幂等导入和 PostgreSQL Hybrid Retrieval。"""

from __future__ import annotations

import hashlib
import math
import re
from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import Any, Protocol

from pydantic import BaseModel, Field, model_validator

try:  # psycopg 是 Agent 的正式依赖；纯离线测试仍可只使用内存 Repository。
    from psycopg_pool import AsyncConnectionPool
except ImportError:  # pragma: no cover - 仅用于没有安装数据库依赖的静态工具
    AsyncConnectionPool = Any  # type: ignore[misc,assignment]


class RetrievalWeights(BaseModel):
    """可配置的混合检索权重；调参由 Validation 评测决定。"""

    lexical: float = Field(default=0.55, ge=0)
    vector: float = Field(default=0.35, ge=0)
    metadata: float = Field(default=0.10, ge=0)
    verified: float = Field(default=0.05, ge=0)
    recency: float = Field(default=0.05, ge=0)


class KnowledgeDocument(BaseModel):
    """可版本化知识文档；tenant/service/environment 是权限过滤边界。"""

    tenant_id: str = Field(default="default", min_length=1, max_length=128)
    document_id: str = Field(min_length=1, max_length=256)
    version: str = Field(min_length=1, max_length=64)
    source_type: str = Field(default="RUNBOOK", min_length=1, max_length=64)
    service_name: str = Field(min_length=1, max_length=128)
    environment: str = Field(min_length=1, max_length=64)
    incident_type: str | None = Field(default=None, max_length=128)
    title: str = Field(min_length=1, max_length=512)
    content: str = Field(min_length=1, max_length=2_000_000)
    source_uri: str | None = Field(default=None, max_length=1_024)
    verified: bool = False
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    content_hash: str = Field(default="", pattern=r"^[0-9a-f]{0,64}$")

    @model_validator(mode="after")
    def derive_hash(self) -> "KnowledgeDocument":
        """对规范化正文计算内容哈希，作为幂等导入依据。"""
        digest = hashlib.sha256(self.content.encode("utf-8")).hexdigest()
        if self.content_hash and self.content_hash != digest:
            raise ValueError("content_hash does not match content")
        return self.model_copy(update={"content_hash": digest})


class KnowledgeChunk(BaseModel):
    """知识文档的可检索分片，保留精确引用所需的版本和哈希。"""

    tenant_id: str
    document_id: str
    version: str
    chunk_id: str
    chunk_index: int = Field(ge=0)
    source_type: str
    service_name: str
    environment: str
    incident_type: str | None = None
    title: str
    content: str
    content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    embedding: list[float] = Field(min_length=64, max_length=64)
    source_uri: str | None = None
    verified: bool = False
    created_at: datetime
    updated_at: datetime


class KnowledgeSearchRequest(BaseModel):
    """检索请求；所有权限和租户过滤字段必须在进入检索前确定。"""

    tenant_id: str = Field(default="default", min_length=1, max_length=128)
    service_name: str = Field(min_length=1, max_length=128)
    environment: str = Field(min_length=1, max_length=64)
    query: str = Field(min_length=1, max_length=4_000)
    incident_type: str | None = Field(default=None, max_length=128)
    verified_only: bool = True
    allowed_source_types: tuple[str, ...] = ()
    limit: int = Field(default=5, ge=1, le=50)
    weights: RetrievalWeights = Field(default_factory=RetrievalWeights)


class ScoreBreakdown(BaseModel):
    """返回可解释的词法、向量、元数据和可信度分数。"""

    lexical: float = Field(ge=0)
    vector: float = Field(ge=0)
    metadata: float = Field(ge=0)
    verified: float = Field(ge=0)
    recency: float = Field(ge=0)
    total: float


class KnowledgeSearchResult(BaseModel):
    """Hybrid Retrieval 的单条结果，能够反查到具体 Chunk。"""

    tenant_id: str
    document_id: str
    chunk_id: str
    version: str
    source_type: str
    service_name: str
    environment: str
    title: str
    content: str
    content_hash: str
    source_uri: str | None = None
    verified: bool = False
    score: float
    score_breakdown: ScoreBreakdown
    created_at: datetime
    updated_at: datetime


class KnowledgeBackendUnavailable(RuntimeError):
    """知识库不可达；RunbookSearch 会回退到已审核的本地知识。"""


class KnowledgeRepository(Protocol):
    async def upsert_document(self, document: KnowledgeDocument) -> list[KnowledgeChunk]:
        """幂等导入文档并返回当前版本的分片。"""

    async def search(self, request: KnowledgeSearchRequest) -> list[KnowledgeSearchResult]:
        """在权限过滤后执行混合检索。"""


def hash_embedding(value: str, dimensions: int = 64) -> list[float]:
    """生成可复现的 64 维词元哈希向量，供离线评测和 pgvector Fixture 使用。"""
    result = [0.0] * dimensions
    for token in _tokens(value):
        digest = hashlib.sha256(token.encode()).digest()
        result[int.from_bytes(digest[:4], "big") % dimensions] += 1.0
    norm = math.sqrt(sum(item * item for item in result)) or 1.0
    return [item / norm for item in result]


def chunk_document(document: KnowledgeDocument, *, max_chars: int = 800) -> list[KnowledgeChunk]:
    """按段落和长度确定性切分文档，重复导入不会改变 Chunk ID。"""
    if max_chars < 128:
        raise ValueError("max_chars must be at least 128")
    paragraphs = [part.strip() for part in re.split(r"\n\s*\n", document.content) if part.strip()]
    pieces: list[str] = []
    for paragraph in paragraphs or [document.content.strip()]:
        while len(paragraph) > max_chars:
            cut = paragraph.rfind(" ", 0, max_chars)
            cut = cut if cut >= max_chars // 2 else max_chars
            pieces.append(paragraph[:cut].strip())
            paragraph = paragraph[cut:].strip()
        if paragraph:
            pieces.append(paragraph)
    chunks: list[KnowledgeChunk] = []
    for index, content in enumerate(pieces):
        digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
        chunk_id = f"{document.document_id}:{document.version}:{index}:{digest[:16]}"
        chunks.append(KnowledgeChunk(
            tenant_id=document.tenant_id,
            document_id=document.document_id,
            version=document.version,
            chunk_id=chunk_id,
            chunk_index=index,
            source_type=document.source_type,
            service_name=document.service_name,
            environment=document.environment,
            incident_type=document.incident_type,
            title=document.title,
            content=content,
            content_hash=digest,
            embedding=hash_embedding(document.title + " " + content),
            source_uri=document.source_uri,
            verified=document.verified,
            created_at=document.created_at,
            updated_at=document.updated_at,
        ))
    return chunks


class InMemoryKnowledgeRepository:
    """离线 Fixture Repository，与 PostgreSQL 共享过滤、排序和引用契约。"""

    def __init__(self, documents: list[KnowledgeDocument] | None = None) -> None:
        self.chunks: dict[str, KnowledgeChunk] = {}
        self.documents: dict[tuple[str, str, str], str] = {}
        for document in documents or []:
            self.documents[(document.tenant_id, document.document_id, document.version)] = document.content_hash
            for chunk in chunk_document(document):
                self.chunks[chunk.chunk_id] = chunk

    async def upsert_document(self, document: KnowledgeDocument) -> list[KnowledgeChunk]:
        """按 tenant/document/version/content_hash 幂等导入。"""
        key = (document.tenant_id, document.document_id, document.version)
        current = [item for item in self.chunks.values()
                   if item.tenant_id == document.tenant_id and item.document_id == document.document_id
                   and item.version == document.version]
        if self.documents.get(key) == document.content_hash:
            return sorted(current, key=lambda item: item.chunk_index)
        for item in current:
            self.chunks.pop(item.chunk_id, None)
        created = chunk_document(document)
        self.chunks.update({item.chunk_id: item for item in created})
        self.documents[key] = document.content_hash
        return created

    async def search(self, request: KnowledgeSearchRequest) -> list[KnowledgeSearchResult]:
        """先按租户、服务、环境、来源和 verified 过滤，再计算混合分。"""
        candidates = [item for item in self.chunks.values()
                      if item.tenant_id == request.tenant_id
                      and item.service_name == request.service_name
                      and item.environment == request.environment
                      and (not request.verified_only or item.verified)
                      and (not request.allowed_source_types or item.source_type in request.allowed_source_types)
                      and (request.incident_type is None or item.incident_type in {None, request.incident_type})]
        query_vector = hash_embedding(request.query)
        ranked: list[KnowledgeSearchResult] = []
        for item in candidates:
            lexical = _lexical_score(request.query, item.title + " " + item.content)
            vector = _cosine(query_vector, item.embedding)
            # 没有任何词法或语义相关性时不返回“看似相似”的知识，避免 Agent 编造依据。
            if lexical <= 0 and vector <= 0.05:
                continue
            metadata = 1.0 if request.incident_type and item.incident_type == request.incident_type else 0.0
            verified = 1.0 if item.verified else 0.0
            recency = _recency_score(item.updated_at)
            weights = request.weights
            total = (weights.lexical * lexical + weights.vector * max(0.0, vector)
                     + weights.metadata * metadata + weights.verified * verified + weights.recency * recency)
            ranked.append(KnowledgeSearchResult(
                tenant_id=item.tenant_id, document_id=item.document_id, chunk_id=item.chunk_id,
                version=item.version, source_type=item.source_type, service_name=item.service_name,
                environment=item.environment, title=item.title, content=item.content,
                content_hash=item.content_hash, source_uri=item.source_uri, verified=item.verified,
                score=round(total, 6), score_breakdown=ScoreBreakdown(
                    lexical=round(lexical, 6), vector=round(max(0.0, vector), 6),
                    metadata=round(metadata, 6), verified=round(verified, 6),
                    recency=round(recency, 6), total=round(total, 6)),
                created_at=item.created_at, updated_at=item.updated_at,
            ))
        ranked.sort(key=lambda item: (-item.score, item.chunk_id))
        return ranked[:request.limit]


class PostgresKnowledgeRepository:
    """PostgreSQL + pgvector Repository；向量 SQL 失败时降级为 PostgreSQL FTS。"""

    def __init__(self, dsn: str, *, min_size: int = 1, max_size: int = 8, pool: Any = None) -> None:
        if pool is None and AsyncConnectionPool is Any:
            raise RuntimeError("psycopg_pool is required for PostgreSQL knowledge repository")
        self.pool = pool or AsyncConnectionPool(dsn, min_size=min_size, max_size=max_size, open=False)
        self._vector_available = True
        self._owns_pool = pool is None
        self._opened = False

    async def open(self) -> None:
        """打开连接池；迁移由 Core 启动流程统一执行。"""
        if self._owns_pool:
            await self.pool.open(wait=True)
            self._opened = True

    async def close(self) -> None:
        """关闭知识库连接池。"""
        if self._owns_pool and self._opened:
            await self.pool.close()

    async def upsert_document(self, document: KnowledgeDocument) -> list[KnowledgeChunk]:
        """在单事务中幂等替换指定文档版本的 Chunk。"""
        chunks = chunk_document(document)
        try:
            if self._owns_pool and not self._opened:
                await self.open()
            async with self.pool.connection() as conn:
                async with conn.transaction():
                    row = await conn.execute(
                        "SELECT content_hash FROM knowledge_documents WHERE tenant_id=%s AND document_id=%s AND version=%s",
                        (document.tenant_id, document.document_id, document.version),
                    )
                    existing = await row.fetchone()
                    if existing and existing[0] == document.content_hash:
                        return chunks
                    await conn.execute(
                        "DELETE FROM knowledge_chunks WHERE tenant_id=%s AND document_id=%s AND version=%s",
                        (document.tenant_id, document.document_id, document.version),
                    )
                    await conn.execute(
                        """INSERT INTO knowledge_documents
                        (tenant_id, document_id, version, source_type, service_name, environment, incident_type,
                         title, content, source_uri, verified, content_hash, created_at, updated_at)
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                        ON CONFLICT (tenant_id, document_id, version) DO UPDATE SET
                          source_type=EXCLUDED.source_type, service_name=EXCLUDED.service_name,
                          environment=EXCLUDED.environment, incident_type=EXCLUDED.incident_type,
                          title=EXCLUDED.title, content=EXCLUDED.content, source_uri=EXCLUDED.source_uri,
                          verified=EXCLUDED.verified, content_hash=EXCLUDED.content_hash,
                          updated_at=EXCLUDED.updated_at""",
                        (document.tenant_id, document.document_id, document.version, document.source_type,
                         document.service_name, document.environment, document.incident_type, document.title,
                         document.content, document.source_uri, document.verified, document.content_hash,
                         document.created_at, document.updated_at),
                    )
                    for chunk in chunks:
                        await conn.execute(
                            """INSERT INTO knowledge_chunks
                            (tenant_id, document_id, version, chunk_id, chunk_index, content, content_hash,
                             embedding, search_vector, created_at, updated_at)
                            VALUES (%s,%s,%s,%s,%s,%s,%s,%s::vector,to_tsvector('simple', %s),%s,%s)""",
                            (chunk.tenant_id, chunk.document_id, chunk.version, chunk.chunk_id, chunk.chunk_index,
                             chunk.content, chunk.content_hash, _vector_literal(chunk.embedding),
                             chunk.title + " " + chunk.content, chunk.created_at, chunk.updated_at),
                        )
            return chunks
        except Exception as exc:
            raise KnowledgeBackendUnavailable("knowledge document import failed") from exc

    async def search(self, request: KnowledgeSearchRequest) -> list[KnowledgeSearchResult]:
        """权限过滤在 WHERE 中完成；pgvector 失败时只切换为 FTS，不让 Run 失败。"""
        try:
            if self._owns_pool and not self._opened:
                await self.open()
            if self._vector_available:
                return await self._search_vector(request)
            return await self._search_lexical(request)
        except Exception:
            self._vector_available = False
            try:
                return await self._search_lexical(request)
            except Exception as exc:
                raise KnowledgeBackendUnavailable("knowledge search backend unavailable") from exc

    async def _search_vector(self, request: KnowledgeSearchRequest) -> list[KnowledgeSearchResult]:
        sql, params = _search_sql(request, vector=True)
        async with self.pool.connection() as conn:
            cursor = await conn.execute(sql, params)
            rows = await cursor.fetchall()
        return [_result_from_row(row) for row in rows]

    async def _search_lexical(self, request: KnowledgeSearchRequest) -> list[KnowledgeSearchResult]:
        sql, params = _search_sql(request, vector=False)
        async with self.pool.connection() as conn:
            cursor = await conn.execute(sql, params)
            rows = await cursor.fetchall()
        return [_result_from_row(row) for row in rows]


def _search_sql(request: KnowledgeSearchRequest, *, vector: bool) -> tuple[str, dict[str, Any]]:
    """构造带前置 ACL/元数据过滤的 pgvector 或 FTS 查询。"""
    source_filter = ""
    if request.allowed_source_types:
        source_filter = " AND d.source_type = ANY(%(allowed_source_types)s)"
    vector_score = "GREATEST(0.0, 1 - (c.embedding <=> %(query_vector)s::vector))" if vector else "0.0"
    lexical_score = "ts_rank_cd(c.search_vector, websearch_to_tsquery('simple', %(query)s))"
    metadata_score = "CASE WHEN %(incident_type)s IS NOT NULL AND d.incident_type=%(incident_type)s THEN 1.0 ELSE 0.0 END"
    vector_filter = f"{lexical_score} > 0 OR {vector_score} > 0.05" if vector else f"{lexical_score} > 0"
    base = f"""FROM knowledge_chunks c JOIN knowledge_documents d
      ON d.tenant_id=c.tenant_id AND d.document_id=c.document_id AND d.version=c.version
      WHERE d.tenant_id=%(tenant_id)s AND d.service_name=%(service_name)s AND d.environment=%(environment)s
        AND (%(verified_only)s = false OR d.verified = true)
        AND (%(incident_type)s IS NULL OR d.incident_type IS NULL OR d.incident_type = %(incident_type)s)
        AND ({vector_filter})""" + source_filter
    sql = f"""SELECT d.tenant_id, d.document_id, c.chunk_id, d.version, d.source_type,
      d.service_name, d.environment, d.title, c.content, c.content_hash, d.source_uri,
      d.verified, {vector_score} AS vector_score,
      {lexical_score} AS lexical_score,
      {metadata_score} AS metadata_score,
      CASE WHEN d.verified THEN 1.0 ELSE 0.0 END AS verified_score,
      LEAST(1.0, 1.0 / (1.0 + EXTRACT(EPOCH FROM (now() - d.updated_at)) / 86400.0)) AS recency_score,
      d.created_at, d.updated_at,
      (%(lexical_weight)s * {lexical_score}
       + %(vector_weight)s * {vector_score}
       + %(metadata_weight)s * {metadata_score}
       + %(verified_weight)s * CASE WHEN d.verified THEN 1.0 ELSE 0.0 END
       + %(recency_weight)s * LEAST(1.0, 1.0 / (1.0 + EXTRACT(EPOCH FROM (now() - d.updated_at)) / 86400.0))) AS total_score
      {base} ORDER BY total_score DESC, c.chunk_id LIMIT %(limit)s"""
    params: dict[str, Any] = {
        "tenant_id": request.tenant_id,
        "service_name": request.service_name,
        "environment": request.environment,
        "verified_only": request.verified_only,
        "incident_type": request.incident_type,
        "query": request.query,
        "query_vector": _vector_literal(hash_embedding(request.query)),
        "limit": request.limit,
        "lexical_weight": request.weights.lexical,
        "vector_weight": request.weights.vector if vector else 0.0,
        "metadata_weight": request.weights.metadata,
        "verified_weight": request.weights.verified,
        "recency_weight": request.weights.recency,
    }
    if request.allowed_source_types:
        params["allowed_source_types"] = list(request.allowed_source_types)
    return sql, params


def _result_from_row(row: tuple[Any, ...]) -> KnowledgeSearchResult:
    """把 SQL 行转换为统一检索结果和分数分解。"""
    (tenant_id, document_id, chunk_id, version, source_type, service_name, environment,
     title, content, content_hash, source_uri, verified, vector_score, lexical_score,
     metadata_score, verified_score, recency_score, created_at, updated_at, total_score) = row
    breakdown = ScoreBreakdown(lexical=float(lexical_score or 0), vector=max(0.0, float(vector_score or 0)),
                               metadata=float(metadata_score or 0), verified=float(verified_score or 0),
                               recency=float(recency_score or 0), total=float(total_score or 0))
    return KnowledgeSearchResult(tenant_id=tenant_id, document_id=document_id, chunk_id=chunk_id,
        version=version, source_type=source_type, service_name=service_name, environment=environment,
        title=title, content=content, content_hash=content_hash, source_uri=source_uri, verified=verified,
        score=breakdown.total, score_breakdown=breakdown, created_at=created_at, updated_at=updated_at)


def _vector_literal(values: list[float]) -> str:
    """将向量安全编码成 pgvector 文本参数，不拼接用户输入。"""
    return "[" + ",".join(f"{value:.8f}" for value in values) + "]"


def _tokens(value: str) -> list[str]:
    """拆分英文、数字和错误码词元，保留版本号与错误码精确匹配能力。"""
    return re.findall(r"[a-z0-9][a-z0-9_.:-]*", value.lower())


def _lexical_score(query: str, content: str) -> float:
    query_terms, content_terms = Counter(_tokens(query)), Counter(_tokens(content))
    if not query_terms:
        return 0.0
    return sum(min(count, content_terms[token]) for token, count in query_terms.items()) / max(1, sum(query_terms.values()))


def _cosine(left: list[float], right: list[float]) -> float:
    return sum(a * b for a, b in zip(left, right, strict=True))


def _recency_score(updated_at: datetime) -> float:
    age = max(0.0, (datetime.now(timezone.utc) - updated_at.astimezone(timezone.utc)).total_seconds())
    return min(1.0, 1.0 / (1.0 + age / 86_400.0))
