CREATE TABLE IF NOT EXISTS agent_runs (
    id UUID PRIMARY KEY,
    incident_id UUID NOT NULL REFERENCES incidents(id) ON DELETE CASCADE,
    status TEXT NOT NULL CHECK (status IN ('PENDING','RUNNING','SUCCEEDED','PARTIAL','FAILED','TIMED_OUT','CANCELLED')),
    current_step TEXT NOT NULL DEFAULT 'queued',
    model TEXT NOT NULL DEFAULT 'deterministic-v1',
    prompt_version TEXT NOT NULL DEFAULT 'phase3-v1',
    deadline_at TIMESTAMPTZ NOT NULL,
    token_budget INT NOT NULL DEFAULT 12000,
    step_budget INT NOT NULL DEFAULT 12,
    result_json JSONB,
    error_message TEXT,
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS agent_runs_one_active_per_incident
    ON agent_runs(incident_id) WHERE status IN ('PENDING','RUNNING');
CREATE INDEX IF NOT EXISTS agent_runs_incident_idx ON agent_runs(incident_id, created_at DESC);

CREATE TABLE IF NOT EXISTS agent_steps (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    agent_run_id UUID NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
    step_key TEXT NOT NULL,
    agent_name TEXT NOT NULL,
    step_type TEXT NOT NULL,
    status TEXT NOT NULL,
    summary TEXT NOT NULL,
    output_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    occurred_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(agent_run_id, step_key)
);
CREATE INDEX IF NOT EXISTS agent_steps_run_idx ON agent_steps(agent_run_id, occurred_at, id);
