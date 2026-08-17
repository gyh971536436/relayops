-- 阶段 5：版本化 Runbook/历史事故知识库。所有检索都必须先按 tenant/service/environment 过滤。
CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS knowledge_documents (
    tenant_id TEXT NOT NULL DEFAULT 'default',
    document_id TEXT NOT NULL,
    version TEXT NOT NULL,
    source_type TEXT NOT NULL DEFAULT 'RUNBOOK',
    service_name TEXT NOT NULL,
    environment TEXT NOT NULL,
    incident_type TEXT,
    title TEXT NOT NULL,
    content TEXT NOT NULL,
    source_uri TEXT,
    verified BOOLEAN NOT NULL DEFAULT FALSE,
    content_hash TEXT NOT NULL CHECK (length(content_hash) = 64),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, document_id, version),
    UNIQUE (tenant_id, document_id, version, content_hash)
);

CREATE INDEX IF NOT EXISTS knowledge_documents_scope_idx
    ON knowledge_documents (tenant_id, service_name, environment, incident_type, verified);
CREATE INDEX IF NOT EXISTS knowledge_documents_hash_idx
    ON knowledge_documents (tenant_id, content_hash);

CREATE TABLE IF NOT EXISTS knowledge_chunks (
    tenant_id TEXT NOT NULL,
    document_id TEXT NOT NULL,
    version TEXT NOT NULL,
    chunk_id TEXT PRIMARY KEY,
    chunk_index INT NOT NULL CHECK (chunk_index >= 0),
    content TEXT NOT NULL,
    content_hash TEXT NOT NULL CHECK (length(content_hash) = 64),
    embedding vector(64) NOT NULL,
    search_vector TSVECTOR NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    FOREIGN KEY (tenant_id, document_id, version)
        REFERENCES knowledge_documents(tenant_id, document_id, version) ON DELETE CASCADE,
    UNIQUE (tenant_id, document_id, version, chunk_index)
);

CREATE INDEX IF NOT EXISTS knowledge_chunks_scope_idx
    ON knowledge_chunks (tenant_id, document_id, version, chunk_index);
CREATE INDEX IF NOT EXISTS knowledge_chunks_fts_idx
    ON knowledge_chunks USING GIN (search_vector);
CREATE INDEX IF NOT EXISTS knowledge_chunks_embedding_idx
    ON knowledge_chunks USING hnsw (embedding vector_cosine_ops);
