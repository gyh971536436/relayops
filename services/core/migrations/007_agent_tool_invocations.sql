CREATE TABLE IF NOT EXISTS agent_tool_invocations (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    agent_run_id UUID NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
    task_id UUID NOT NULL REFERENCES agent_tasks(id) ON DELETE CASCADE,
    checkpoint_id UUID REFERENCES agent_checkpoints(id) ON DELETE SET NULL,
    invocation_key TEXT NOT NULL UNIQUE,
    skill_id TEXT NOT NULL,
    skill_version TEXT NOT NULL,
    agent_name TEXT NOT NULL,
    tool_name TEXT NOT NULL,
    tool_version TEXT NOT NULL,
    arguments_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    arguments_sha256 TEXT NOT NULL,
    risk_level TEXT NOT NULL CHECK (risk_level IN ('L0','L1','L2','L3')),
    policy_decision TEXT NOT NULL CHECK (policy_decision IN ('ALLOWED','DENIED')),
    status TEXT NOT NULL CHECK (status IN ('PENDING','RUNNING','SUCCEEDED','FAILED','TIMED_OUT','DENIED')),
    result_summary_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    error_code TEXT,
    latency_ms BIGINT,
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS agent_tool_invocations_run_idx
    ON agent_tool_invocations(agent_run_id, created_at, id);
