CREATE TABLE IF NOT EXISTS agent_tasks (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    agent_run_id UUID NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
    task_type TEXT NOT NULL CHECK (task_type IN ('INVESTIGATION','VERIFICATION')),
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','LEASED','SUCCEEDED','FAILED','CANCELLED','DEAD')),
    input_json JSONB NOT NULL,
    current_stage TEXT NOT NULL DEFAULT 'QUEUED',
    attempt INT NOT NULL DEFAULT 0,
    max_attempts INT NOT NULL DEFAULT 3 CHECK (max_attempts > 0),
    deadline_at TIMESTAMPTZ NOT NULL,
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    lease_owner TEXT,
    lease_until TIMESTAMPTZ,
    heartbeat_at TIMESTAMPTZ,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ,
    UNIQUE(agent_run_id, task_type)
);

CREATE INDEX IF NOT EXISTS agent_tasks_claim_idx ON agent_tasks(status, available_at, created_at)
    WHERE status IN ('PENDING','LEASED');

CREATE TABLE IF NOT EXISTS agent_checkpoints (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    agent_run_id UUID NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
    task_id UUID NOT NULL REFERENCES agent_tasks(id) ON DELETE CASCADE,
    sequence BIGINT NOT NULL,
    stage TEXT NOT NULL,
    graph_version TEXT NOT NULL,
    skill_id TEXT,
    skill_version TEXT,
    state_json JSONB NOT NULL,
    state_sha256 TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(task_id, sequence),
    UNIQUE(task_id, stage)
);

CREATE INDEX IF NOT EXISTS agent_checkpoints_run_idx ON agent_checkpoints(agent_run_id, sequence DESC);
