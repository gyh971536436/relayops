-- 告警幂等键必须包含租户；相同 source/fingerprint 在不同租户不能串到同一 Incident。
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default';
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default';

UPDATE incidents i SET tenant_id=a.tenant_id
FROM incident_assignments a
WHERE a.incident_id=i.id AND i.tenant_id<>a.tenant_id;

UPDATE alerts a SET tenant_id=i.tenant_id
FROM incidents i
WHERE i.id=a.incident_id AND a.tenant_id<>i.tenant_id;

DROP INDEX IF EXISTS incidents_open_fingerprint_uq;
CREATE UNIQUE INDEX IF NOT EXISTS incidents_open_tenant_fingerprint_uq
    ON incidents(tenant_id,alert_fingerprint)
    WHERE alert_fingerprint IS NOT NULL AND status NOT IN ('RESOLVED','CLOSED');

ALTER TABLE alerts DROP CONSTRAINT IF EXISTS alerts_source_fingerprint_key;
CREATE UNIQUE INDEX IF NOT EXISTS alerts_tenant_source_fingerprint_uq
    ON alerts(tenant_id,source,fingerprint);

CREATE INDEX IF NOT EXISTS incidents_tenant_created_idx ON incidents(tenant_id,created_at DESC,id DESC);
