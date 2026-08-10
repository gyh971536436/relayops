CREATE TABLE IF NOT EXISTS service_heartbeats (
    service_name TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'RUNNING',
    last_seen TIMESTAMPTZ NOT NULL DEFAULT now(),
    metadata_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (service_name, instance_id)
);

CREATE INDEX IF NOT EXISTS idx_service_heartbeats_last_seen
    ON service_heartbeats(service_name, last_seen DESC);
