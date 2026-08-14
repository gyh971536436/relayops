-- Stage 5: ownership routing and durable incident participants.
-- Presence remains ephemeral in Redis; these tables are the authorization source of truth.
CREATE TABLE IF NOT EXISTS teams (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id TEXT NOT NULL DEFAULT 'default',
    slug TEXT NOT NULL,
    display_name TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, slug)
);

CREATE TABLE IF NOT EXISTS team_members (
    team_id UUID NOT NULL REFERENCES teams(id) ON DELETE CASCADE,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    role TEXT NOT NULL CHECK (role IN ('LEAD','ON_CALL','MEMBER')),
    active BOOLEAN NOT NULL DEFAULT true,
    joined_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (team_id, user_id)
);

CREATE TABLE IF NOT EXISTS service_ownership (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id TEXT NOT NULL,
    service_pattern TEXT NOT NULL,
    environment_pattern TEXT NOT NULL DEFAULT '*',
    team_id UUID NOT NULL REFERENCES teams(id) ON DELETE CASCADE,
    priority INT NOT NULL DEFAULT 100,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, service_pattern, environment_pattern, team_id)
);
CREATE INDEX IF NOT EXISTS service_ownership_route_idx
    ON service_ownership(tenant_id, service_pattern, environment_pattern, priority);

CREATE TABLE IF NOT EXISTS routing_rules (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_pattern TEXT NOT NULL DEFAULT '*',
    service_pattern TEXT NOT NULL DEFAULT '*',
    environment_pattern TEXT NOT NULL DEFAULT '*',
    severity_pattern TEXT NOT NULL DEFAULT '*',
    team_id UUID NOT NULL REFERENCES teams(id) ON DELETE CASCADE,
    priority INT NOT NULL DEFAULT 100,
    enabled BOOLEAN NOT NULL DEFAULT true,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (severity_pattern IN ('*','SEV1','SEV2','SEV3','SEV4'))
);
CREATE INDEX IF NOT EXISTS routing_rules_match_idx
    ON routing_rules(enabled, priority, tenant_pattern, service_pattern, environment_pattern, severity_pattern);

CREATE TABLE IF NOT EXISTS escalation_policies (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    team_id UUID NOT NULL REFERENCES teams(id) ON DELETE CASCADE,
    severity TEXT NOT NULL CHECK (severity IN ('SEV1','SEV2','SEV3','SEV4')),
    after_seconds INT NOT NULL CHECK (after_seconds >= 0),
    target_team_id UUID REFERENCES teams(id) ON DELETE CASCADE,
    target_user_id UUID REFERENCES users(id) ON DELETE CASCADE,
    action TEXT NOT NULL CHECK (action IN ('NOTIFY_LEAD','ADD_TEAM','ADD_USER')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (target_team_id IS NOT NULL OR target_user_id IS NOT NULL OR action='NOTIFY_LEAD')
);

CREATE TABLE IF NOT EXISTS incident_assignments (
    incident_id UUID PRIMARY KEY REFERENCES incidents(id) ON DELETE CASCADE,
    tenant_id TEXT NOT NULL,
    owner_team_id UUID NOT NULL REFERENCES teams(id),
    routing_rule_id UUID REFERENCES routing_rules(id) ON DELETE SET NULL,
    routing_reason JSONB NOT NULL DEFAULT '{}'::jsonb,
    assigned_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS incident_participants (
    incident_id UUID NOT NULL REFERENCES incidents(id) ON DELETE CASCADE,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    role TEXT NOT NULL CHECK (role IN ('COMMANDER','RESPONDER','OBSERVER')),
    source TEXT NOT NULL CHECK (source IN ('CREATOR','ROUTING','INVITED','MIGRATION')),
    invited_by UUID REFERENCES users(id) ON DELETE SET NULL,
    joined_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (incident_id, user_id)
);
CREATE INDEX IF NOT EXISTS incident_participants_user_idx ON incident_participants(user_id, incident_id);

CREATE TABLE IF NOT EXISTS incident_agent_participants (
    incident_id UUID NOT NULL REFERENCES incidents(id) ON DELETE CASCADE,
    agent_key TEXT NOT NULL,
    display_name TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT 'INVESTIGATOR' CHECK (role IN ('INVESTIGATOR','VERIFIER')),
    joined_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (incident_id, agent_key)
);

CREATE TABLE IF NOT EXISTS incident_escalations (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    incident_id UUID NOT NULL REFERENCES incidents(id) ON DELETE CASCADE,
    policy_id UUID NOT NULL REFERENCES escalation_policies(id) ON DELETE CASCADE,
    due_at TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','APPLIED','CANCELLED')),
    applied_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (incident_id, policy_id)
);
CREATE INDEX IF NOT EXISTS incident_escalations_due_idx ON incident_escalations(due_at, id)
    WHERE status='PENDING';

-- Existing rooms remain accessible after the additive migration.
INSERT INTO incident_participants(incident_id,user_id,role,source,joined_at)
SELECT r.incident_id,rm.user_id,
       CASE WHEN rm.role='COMMANDER' THEN 'COMMANDER' ELSE 'RESPONDER' END,
       'MIGRATION',rm.joined_at
FROM room_members rm JOIN rooms r ON r.id=rm.room_id
ON CONFLICT (incident_id,user_id) DO NOTHING;

INSERT INTO incident_agent_participants(incident_id,agent_key,display_name,role)
SELECT id,'coordinator','AI Coordinator','INVESTIGATOR' FROM incidents
ON CONFLICT (incident_id,agent_key) DO NOTHING;
