ALTER TABLE agent_runs DROP CONSTRAINT IF EXISTS agent_runs_status_check;
ALTER TABLE agent_runs ADD CONSTRAINT agent_runs_status_check CHECK (status IN (
    'PENDING','RUNNING','SUCCEEDED','PARTIAL','FAILED','TIMED_OUT','CANCELLED',
    'WAITING_APPROVAL','EXECUTING','VERIFYING'
));

DROP INDEX IF EXISTS agent_runs_one_active_per_incident;
CREATE UNIQUE INDEX agent_runs_one_active_per_incident ON agent_runs(incident_id)
    WHERE status IN ('PENDING','RUNNING','WAITING_APPROVAL','EXECUTING','VERIFYING');

CREATE TABLE IF NOT EXISTS tool_calls (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    agent_run_id UUID NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
    incident_id UUID NOT NULL REFERENCES incidents(id) ON DELETE CASCADE,
    tool_name TEXT NOT NULL,
    arguments_json JSONB NOT NULL,
    risk_level TEXT NOT NULL CHECK (risk_level IN ('L0','L1','L2','L3')),
    idempotency_key TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL CHECK (status IN (
        'WAITING_APPROVAL','APPROVED','REJECTED','RUNNING','SUCCEEDED',
        'FAILED_RETRYABLE','FAILED_FINAL','UNKNOWN_OUTCOME'
    )),
    result_json JSONB,
    error_code TEXT,
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS tool_calls_incident_idx ON tool_calls(incident_id, created_at DESC);

CREATE TABLE IF NOT EXISTS approvals (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tool_call_id UUID NOT NULL UNIQUE REFERENCES tool_calls(id) ON DELETE CASCADE,
    status TEXT NOT NULL CHECK (status IN ('PENDING','APPROVED','REJECTED','EXPIRED')),
    requested_by TEXT NOT NULL DEFAULT 'remediation_agent',
    decided_by UUID REFERENCES users(id),
    reason TEXT,
    expires_at TIMESTAMPTZ NOT NULL,
    decided_at TIMESTAMPTZ,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS approvals_pending_idx ON approvals(expires_at) WHERE status='PENDING';
