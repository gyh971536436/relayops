package storage

import (
	"context"
	"fmt"
)

func (s *Store) PrometheusSnapshot(ctx context.Context) (string, error) {
	var outbox, agentPending, agentDead, executionPending, executionUnknown int64
	var oldest float64
	err := s.pool.QueryRow(ctx, `SELECT
 (SELECT count(*) FROM outbox_messages WHERE status IN('PENDING','PROCESSING')),
 COALESCE((SELECT extract(epoch from now()-min(created_at)) FROM outbox_messages WHERE status IN('PENDING','PROCESSING')),0),
 (SELECT count(*) FROM agent_tasks WHERE status IN('PENDING','LEASED')),
 (SELECT count(*) FROM agent_tasks WHERE status='DEAD'),
 (SELECT count(*) FROM execution_tasks WHERE status IN('PENDING','LEASED','FAILED_RETRYABLE')),
 (SELECT count(*) FROM execution_tasks WHERE status='UNKNOWN_OUTCOME')`).Scan(&outbox, &oldest, &agentPending, &agentDead, &executionPending, &executionUnknown)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("# TYPE relayops_outbox_backlog gauge\nrelayops_outbox_backlog %d\nrelayops_outbox_oldest_age_seconds %.3f\nrelayops_agent_tasks_active %d\nrelayops_agent_tasks_dead %d\nrelayops_execution_tasks_active %d\nrelayops_execution_unknown_outcome %d\n", outbox, oldest, agentPending, agentDead, executionPending, executionUnknown), nil
}
