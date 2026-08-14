-- Stage 1: immutable alert events and asynchronous normalization pipeline.
CREATE TABLE IF NOT EXISTS alert_events (
    id UUID PRIMARY KEY,
    idempotency_key TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    source TEXT NOT NULL,
    source_event_id TEXT NOT NULL,
    service_name TEXT NOT NULL,
    environment TEXT NOT NULL,
    region TEXT NOT NULL,
    alert_class TEXT NOT NULL,
    severity TEXT NOT NULL CHECK (severity IN ('SEV1','SEV2','SEV3','SEV4')),
    status TEXT NOT NULL CHECK (status IN ('FIRING','RESOLVED')),
    event_time TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL,
    schema_version TEXT NOT NULL,
    payload_json JSONB NOT NULL,
    processing_status TEXT NOT NULL DEFAULT 'RECEIVED'
        CHECK (processing_status IN ('RECEIVED','NORMALIZED','PROJECTED','FAILED')),
    normalized_at TIMESTAMPTZ,
    projected_at TIMESTAMPTZ,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, source, source_event_id),
    UNIQUE (tenant_id, idempotency_key)
);

CREATE INDEX IF NOT EXISTS alert_events_processing_idx
    ON alert_events(processing_status, received_at);
CREATE INDEX IF NOT EXISTS alert_events_tenant_time_idx
    ON alert_events(tenant_id, event_time DESC);
