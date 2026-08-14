-- Stage 2: deterministic alert grouping, topology inhibition and explainable decisions.
CREATE TABLE IF NOT EXISTS service_catalog (
    tenant_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    service_name TEXT NOT NULL,
    owner_team TEXT NOT NULL DEFAULT 'platform',
    metadata_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, environment, service_name)
);

CREATE TABLE IF NOT EXISTS service_dependencies (
    tenant_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    service_name TEXT NOT NULL,
    depends_on_service TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, environment, service_name, depends_on_service),
    CHECK (service_name <> depends_on_service)
);

CREATE TABLE IF NOT EXISTS alert_groups (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id TEXT NOT NULL,
    group_key TEXT NOT NULL,
    group_key_version TEXT NOT NULL,
    group_features_json JSONB NOT NULL,
    generation INT NOT NULL CHECK (generation > 0),
    state TEXT NOT NULL CHECK (state IN ('OPEN','FIRING','ACKNOWLEDGED','SILENCED','RESOLVED')),
    service_name TEXT NOT NULL,
    environment TEXT NOT NULL,
    region TEXT NOT NULL,
    alert_class TEXT NOT NULL,
    severity TEXT NOT NULL CHECK (severity IN ('SEV1','SEV2','SEV3','SEV4')),
    title TEXT NOT NULL,
    alert_count BIGINT NOT NULL DEFAULT 0 CHECK (alert_count >= 0),
    incident_id UUID REFERENCES incidents(id) ON DELETE SET NULL,
    inhibited_by_group_id UUID REFERENCES alert_groups(id) ON DELETE SET NULL,
    window_start TIMESTAMPTZ NOT NULL,
    last_event_at TIMESTAMPTZ NOT NULL,
    state_changed_at TIMESTAMPTZ NOT NULL,
    ready_at TIMESTAMPTZ NOT NULL,
    next_update_at TIMESTAMPTZ NOT NULL,
    next_repeat_at TIMESTAMPTZ,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, group_key, generation)
);

CREATE INDEX IF NOT EXISTS alert_groups_ready_idx ON alert_groups(ready_at)
    WHERE state='OPEN' AND incident_id IS NULL AND inhibited_by_group_id IS NULL;
CREATE INDEX IF NOT EXISTS alert_groups_incident_idx ON alert_groups(incident_id, updated_at DESC);
CREATE INDEX IF NOT EXISTS alert_groups_topology_idx ON alert_groups(tenant_id,environment,service_name,state,last_event_at DESC);

CREATE TABLE IF NOT EXISTS alert_group_members (
    alert_group_id UUID NOT NULL REFERENCES alert_groups(id) ON DELETE CASCADE,
    alert_event_id UUID NOT NULL UNIQUE REFERENCES alert_events(id) ON DELETE CASCADE,
    status TEXT NOT NULL CHECK (status IN ('FIRING','RESOLVED')),
    effective_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (alert_group_id, alert_event_id)
);

CREATE TABLE IF NOT EXISTS correlation_decisions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    alert_event_id UUID NOT NULL REFERENCES alert_events(id) ON DELETE CASCADE,
    alert_group_id UUID NOT NULL REFERENCES alert_groups(id) ON DELETE CASCADE,
    incident_id UUID REFERENCES incidents(id) ON DELETE SET NULL,
    decision_type TEXT NOT NULL CHECK (decision_type IN ('NEW_GROUP','EXACT_GROUP','NEW_GENERATION','TOPOLOGY_INHIBITED','LATE_EVENT')),
    strategy_version TEXT NOT NULL,
    decision_hash TEXT NOT NULL,
    confidence DOUBLE PRECISION NOT NULL CHECK (confidence >= 0 AND confidence <= 1),
    reason TEXT NOT NULL,
    features_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (alert_event_id, strategy_version),
    UNIQUE (decision_hash)
);

CREATE TABLE IF NOT EXISTS incident_relations (
    parent_incident_id UUID NOT NULL REFERENCES incidents(id) ON DELETE CASCADE,
    child_incident_id UUID NOT NULL REFERENCES incidents(id) ON DELETE CASCADE,
    relation_type TEXT NOT NULL CHECK (relation_type IN ('ROOT_CAUSE','SYMPTOM','DUPLICATE')),
    reason TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (parent_incident_id, child_incident_id, relation_type),
    CHECK (parent_incident_id <> child_incident_id)
);

-- Wildcard topology is only demo seed data. Exact tenant rules take precedence in queries.
INSERT INTO service_dependencies(tenant_id,environment,service_name,depends_on_service) VALUES
('*','*','gateway','order'),
('*','*','order','payment'),
('*','*','payment','postgres')
ON CONFLICT DO NOTHING;
