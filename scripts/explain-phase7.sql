-- Run with: psql "$DATABASE_URL" -f scripts/explain-phase7.sql
-- Expected: index/bitmap scans for the cursor, membership, claim and unknown
-- execution paths once the tables contain representative data.
EXPLAIN (ANALYZE, BUFFERS)
SELECT id,room_seq,event_type,created_at FROM room_events
WHERE room_id='00000000-0000-0000-0000-000000000000' AND room_seq>0
ORDER BY room_seq LIMIT 100;

EXPLAIN (ANALYZE, BUFFERS)
SELECT room_id FROM room_members
WHERE user_id='00000000-0000-0000-0000-000000000000';

EXPLAIN (ANALYZE, BUFFERS)
SELECT id FROM execution_tasks
WHERE status IN('PENDING','FAILED_RETRYABLE') AND available_at<=now()
ORDER BY available_at LIMIT 1;

EXPLAIN (ANALYZE, BUFFERS)
SELECT id FROM execution_tasks
WHERE status='UNKNOWN_OUTCOME' AND available_at<=now()
ORDER BY updated_at LIMIT 20;
