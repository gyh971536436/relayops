CREATE TABLE IF NOT EXISTS agent_feedback (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(), agent_run_id UUID NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
    source TEXT NOT NULL CHECK(source IN ('HUMAN','EVAL','VERIFICATION','SYSTEM')),
    label TEXT NOT NULL CHECK(label IN ('ACCEPTED','INCORRECT','PARTIAL','UNSAFE','UNHELPFUL')),
    failure_category TEXT, comment TEXT NOT NULL DEFAULT '', evidence_refs JSONB NOT NULL DEFAULT '[]'::jsonb,
    created_by UUID REFERENCES users(id), created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS agent_feedback_run_idx ON agent_feedback(agent_run_id,created_at);

CREATE TABLE IF NOT EXISTS agent_artifact_releases (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(), artifact_type TEXT NOT NULL CHECK(artifact_type IN ('PROMPT','SKILL','POLICY')),
    artifact_id TEXT NOT NULL, version TEXT NOT NULL, sha256 TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'CANDIDATE' CHECK(status IN ('CANDIDATE','VALIDATED','SHADOW','ACTIVE','REJECTED','ROLLED_BACK')),
    baseline_version TEXT, candidate_diff JSONB NOT NULL, eval_report_ref TEXT,
    validation_metrics JSONB NOT NULL DEFAULT '{}'::jsonb, holdout_metrics JSONB NOT NULL DEFAULT '{}'::jsonb,
    approved_by UUID REFERENCES users(id), created_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(), activated_at TIMESTAMPTZ,
    UNIQUE(artifact_type,artifact_id,version)
);
CREATE UNIQUE INDEX IF NOT EXISTS artifact_one_active_idx ON agent_artifact_releases(artifact_type,artifact_id) WHERE status='ACTIVE';
