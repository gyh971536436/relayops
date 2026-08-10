CREATE TABLE IF NOT EXISTS agent_trace_events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    trace_id TEXT NOT NULL,
    agent_run_id UUID NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
    task_id UUID REFERENCES agent_tasks(id) ON DELETE SET NULL,
    parent_event_id UUID REFERENCES agent_trace_events(id) ON DELETE SET NULL,
    event_key TEXT NOT NULL,
    event_type TEXT NOT NULL,
    stage TEXT,
    agent_name TEXT,
    skill_id TEXT,
    skill_version TEXT,
    tool_invocation_id UUID REFERENCES agent_tool_invocations(id) ON DELETE SET NULL,
    checkpoint_id UUID REFERENCES agent_checkpoints(id) ON DELETE SET NULL,
    status TEXT NOT NULL,
    attributes_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    content_sha256 TEXT,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(agent_run_id, event_key)
);
CREATE INDEX IF NOT EXISTS agent_trace_events_run_idx ON agent_trace_events(agent_run_id, occurred_at, id);

CREATE TABLE IF NOT EXISTS agent_model_calls (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(), trace_id TEXT NOT NULL,
    agent_run_id UUID NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
    call_key TEXT NOT NULL,
    stage TEXT NOT NULL, agent_name TEXT NOT NULL, model TEXT NOT NULL, prompt_version TEXT NOT NULL,
    request_sha256 TEXT NOT NULL, response_sha256 TEXT, input_tokens INT NOT NULL DEFAULT 0,
    output_tokens INT NOT NULL DEFAULT 0, latency_ms BIGINT, status TEXT NOT NULL, error_code TEXT,
    started_at TIMESTAMPTZ NOT NULL, finished_at TIMESTAMPTZ, created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS agent_model_calls_key_uq ON agent_model_calls(agent_run_id,call_key);
CREATE INDEX IF NOT EXISTS agent_model_calls_run_idx ON agent_model_calls(agent_run_id, started_at);
