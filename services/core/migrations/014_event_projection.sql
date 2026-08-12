-- Kafka Consumer 的幂等读模型：每个 Consumer Group 独立维护自己的投影。
CREATE TABLE IF NOT EXISTS room_event_projections (
    consumer_name TEXT NOT NULL,
    event_id UUID NOT NULL,
    room_id UUID NOT NULL,
    room_seq BIGINT NOT NULL,
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    headers JSONB NOT NULL DEFAULT '{}'::jsonb,
    consumed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_name, event_id),
    UNIQUE (consumer_name, room_id, room_seq)
);

CREATE INDEX IF NOT EXISTS room_event_projection_room_idx
    ON room_event_projections(consumer_name, room_id, room_seq);
