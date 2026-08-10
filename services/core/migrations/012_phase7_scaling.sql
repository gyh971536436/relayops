-- Access-path indexes derived from the actual Phase 7 queries.
CREATE INDEX IF NOT EXISTS room_members_user_room_idx ON room_members(user_id, room_id);
CREATE INDEX IF NOT EXISTS tool_calls_run_created_idx ON tool_calls(agent_run_id, created_at DESC);
CREATE INDEX IF NOT EXISTS execution_tasks_unknown_idx ON execution_tasks(available_at, updated_at)
    WHERE status='UNKNOWN_OUTCOME';
CREATE INDEX IF NOT EXISTS execution_attempts_task_started_idx ON execution_attempts(task_id, started_at DESC);
CREATE INDEX IF NOT EXISTS outbox_dead_created_idx ON outbox_messages(created_at)
    WHERE status='DEAD';

-- Protect task invariants that are otherwise easy to violate during manual
-- operations or future migrations.
ALTER TABLE execution_tasks DROP CONSTRAINT IF EXISTS execution_tasks_attempt_bounds;
ALTER TABLE execution_tasks ADD CONSTRAINT execution_tasks_attempt_bounds
    CHECK(attempt >= 0 AND max_attempts > 0 AND attempt <= max_attempts);
