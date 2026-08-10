ALTER TABLE users ADD COLUMN IF NOT EXISTS system_role TEXT NOT NULL DEFAULT 'RESPONDER'
    CHECK(system_role IN ('VIEWER','RESPONDER','APPROVER','ADMIN'));
UPDATE users SET system_role='ADMIN' WHERE email='commander@relayops.local';

ALTER TABLE tool_calls DROP CONSTRAINT IF EXISTS tool_calls_status_check;
ALTER TABLE tool_calls ADD CONSTRAINT tool_calls_status_check CHECK(status IN(
 'WAITING_APPROVAL','APPROVED','REJECTED','QUEUED','RUNNING','SUCCEEDED','FAILED_RETRYABLE','FAILED_FINAL','UNKNOWN_OUTCOME'));

CREATE TABLE IF NOT EXISTS execution_tasks(
 id UUID PRIMARY KEY DEFAULT gen_random_uuid(), tool_call_id UUID NOT NULL UNIQUE REFERENCES tool_calls(id) ON DELETE CASCADE,
 status TEXT NOT NULL DEFAULT 'PENDING' CHECK(status IN('PENDING','LEASED','SUCCEEDED','FAILED_RETRYABLE','FAILED_FINAL','UNKNOWN_OUTCOME','DEAD')),
 attempt INT NOT NULL DEFAULT 0,max_attempts INT NOT NULL DEFAULT 3,lease_owner TEXT,lease_until TIMESTAMPTZ,
 available_at TIMESTAMPTZ NOT NULL DEFAULT now(),last_error TEXT,created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),finished_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS execution_tasks_claim_idx ON execution_tasks(status,available_at) WHERE status IN('PENDING','LEASED','FAILED_RETRYABLE');

CREATE TABLE IF NOT EXISTS execution_attempts(
 id UUID PRIMARY KEY DEFAULT gen_random_uuid(),task_id UUID NOT NULL REFERENCES execution_tasks(id) ON DELETE CASCADE,
 tool_call_id UUID NOT NULL REFERENCES tool_calls(id) ON DELETE CASCADE,idempotency_key TEXT NOT NULL,
 request_sha256 TEXT NOT NULL,executor_instance TEXT NOT NULL,status TEXT NOT NULL,
 response_summary_json JSONB NOT NULL DEFAULT '{}'::jsonb,started_at TIMESTAMPTZ NOT NULL DEFAULT now(),finished_at TIMESTAMPTZ,
 UNIQUE(idempotency_key,request_sha256,executor_instance)
);
