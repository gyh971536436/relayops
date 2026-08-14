-- 阶段 3：持久化准入属性、公平调度状态和 Lease fencing token。
ALTER TABLE agent_tasks ADD COLUMN IF NOT EXISTS tenant_id TEXT NOT NULL DEFAULT 'default';
ALTER TABLE agent_tasks ADD COLUMN IF NOT EXISTS incident_id UUID REFERENCES incidents(id) ON DELETE CASCADE;
ALTER TABLE agent_tasks ADD COLUMN IF NOT EXISTS severity TEXT NOT NULL DEFAULT 'SEV3';
ALTER TABLE agent_tasks ADD COLUMN IF NOT EXISTS priority INT NOT NULL DEFAULT 30;
ALTER TABLE agent_tasks ADD COLUMN IF NOT EXISTS fencing_token BIGINT NOT NULL DEFAULT 0;
ALTER TABLE agent_tasks ADD COLUMN IF NOT EXISTS degradation_level TEXT NOT NULL DEFAULT 'NORMAL';

UPDATE agent_tasks t SET incident_id=ar.incident_id FROM agent_runs ar
WHERE t.agent_run_id=ar.id AND t.incident_id IS NULL;
ALTER TABLE agent_tasks ALTER COLUMN incident_id SET NOT NULL;

ALTER TABLE agent_tasks DROP CONSTRAINT IF EXISTS agent_tasks_severity_check;
ALTER TABLE agent_tasks ADD CONSTRAINT agent_tasks_severity_check
    CHECK (severity IN ('SEV1','SEV2','SEV3','SEV4'));
ALTER TABLE agent_tasks DROP CONSTRAINT IF EXISTS agent_tasks_degradation_check;
ALTER TABLE agent_tasks ADD CONSTRAINT agent_tasks_degradation_check
    CHECK (degradation_level IN ('NORMAL','DEGRADED','CRITICAL'));

CREATE INDEX IF NOT EXISTS agent_tasks_fair_claim_idx
    ON agent_tasks(status,tenant_id,priority,available_at,created_at)
    WHERE status IN ('PENDING','LEASED');
CREATE INDEX IF NOT EXISTS agent_tasks_active_tenant_idx
    ON agent_tasks(tenant_id,lease_until) WHERE status='LEASED';

CREATE TABLE IF NOT EXISTS agent_scheduler_tenants (
    tenant_id TEXT PRIMARY KEY,
    weight DOUBLE PRECISION NOT NULL DEFAULT 1 CHECK (weight > 0 AND weight <= 100),
    virtual_runtime DOUBLE PRECISION NOT NULL DEFAULT 0,
    last_dispatched_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS agent_admission_decisions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id TEXT NOT NULL,
    incident_id UUID NOT NULL REFERENCES incidents(id) ON DELETE CASCADE,
    severity TEXT NOT NULL,
    decision TEXT NOT NULL CHECK (decision IN ('ADMITTED','REJECTED','DEFERRED')),
    overload_level TEXT NOT NULL CHECK (overload_level IN ('NORMAL','DEGRADED','CRITICAL')),
    reason TEXT NOT NULL,
    global_active INT NOT NULL,
    tenant_active INT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS agent_admission_recent_idx
    ON agent_admission_decisions(created_at DESC,decision,tenant_id);
