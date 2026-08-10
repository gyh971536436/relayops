ALTER TABLE agent_checkpoints ADD COLUMN IF NOT EXISTS manifest_sha256 TEXT;
