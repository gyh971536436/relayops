// operational_metrics.go 输出由数据库计算的积压和连接池 Gauge 指标。
package storage

import (
	"context"
	"fmt"
)

// PrometheusSnapshot 聚合 Outbox、Agent Task、执行任务、告警流水与连接池积压为 Prometheus 文本。Core /metrics 用它暴露运维 Gauge。
func (s *Store) PrometheusSnapshot(ctx context.Context) (string, error) {
	var outbox, agentPending, agentDead, executionPending, executionUnknown int64
	var alertReceived, alertNormalized, alertProjected, alertFailed int64
	var groupsOpen, groupsFiring, groupsResolved, groupsInhibited int64
	var agentLeased, agentDegraded, agentCritical, admissionAdmitted, admissionRejected int64
	var oldest, alertReceivedOldest, alertNormalizedOldest, agentQueueWait float64
	err := s.pool.QueryRow(ctx, `SELECT
 (SELECT count(*) FROM outbox_messages WHERE status IN('PENDING','PROCESSING')),
 COALESCE((SELECT extract(epoch from now()-min(created_at)) FROM outbox_messages WHERE status IN('PENDING','PROCESSING')),0),
 (SELECT count(*) FROM agent_tasks WHERE status IN('PENDING','LEASED')),
 (SELECT count(*) FROM agent_tasks WHERE status='DEAD'),
 (SELECT count(*) FROM execution_tasks WHERE status IN('PENDING','LEASED','FAILED_RETRYABLE')),
 (SELECT count(*) FROM execution_tasks WHERE status='UNKNOWN_OUTCOME'),
 (SELECT count(*) FROM alert_events WHERE processing_status='RECEIVED'),
 (SELECT count(*) FROM alert_events WHERE processing_status='NORMALIZED'),
 (SELECT count(*) FROM alert_events WHERE processing_status='PROJECTED'),
 (SELECT count(*) FROM alert_events WHERE processing_status='FAILED'),
 COALESCE((SELECT extract(epoch from now()-min(received_at)) FROM alert_events WHERE processing_status='RECEIVED'),0),
 COALESCE((SELECT extract(epoch from now()-min(normalized_at)) FROM alert_events WHERE processing_status='NORMALIZED'),0),
 (SELECT count(*) FROM alert_groups WHERE state='OPEN'),
 (SELECT count(*) FROM alert_groups WHERE state='FIRING'),
 (SELECT count(*) FROM alert_groups WHERE state='RESOLVED'),
 (SELECT count(*) FROM alert_groups WHERE inhibited_by_group_id IS NOT NULL),
 (SELECT count(*) FROM agent_tasks WHERE status='LEASED' AND lease_until>now()),
 (SELECT count(*) FROM agent_tasks WHERE status='LEASED' AND degradation_level='DEGRADED'),
 (SELECT count(*) FROM agent_tasks WHERE status='LEASED' AND degradation_level='CRITICAL'),
 (SELECT count(*) FROM agent_admission_decisions WHERE decision='ADMITTED'),
 (SELECT count(*) FROM agent_admission_decisions WHERE decision='REJECTED'),
 COALESCE((SELECT extract(epoch from now()-min(created_at)) FROM agent_tasks WHERE status='PENDING'),0)`).Scan(&outbox, &oldest, &agentPending, &agentDead, &executionPending, &executionUnknown, &alertReceived, &alertNormalized, &alertProjected, &alertFailed, &alertReceivedOldest, &alertNormalizedOldest, &groupsOpen, &groupsFiring, &groupsResolved, &groupsInhibited, &agentLeased, &agentDegraded, &agentCritical, &admissionAdmitted, &admissionRejected, &agentQueueWait)
	if err != nil {
		return "", err
	}
	pool := s.pool.Stat()
	return fmt.Sprintf("# TYPE relayops_outbox_backlog gauge\nrelayops_outbox_backlog %d\nrelayops_outbox_oldest_age_seconds %.3f\nrelayops_agent_tasks_active %d\nrelayops_agent_tasks_dead %d\nrelayops_execution_tasks_active %d\nrelayops_execution_unknown_outcome %d\n# TYPE relayops_alert_events gauge\nrelayops_alert_events{state=\"received\"} %d\nrelayops_alert_events{state=\"normalized\"} %d\nrelayops_alert_events{state=\"projected\"} %d\nrelayops_alert_events{state=\"failed\"} %d\n# TYPE relayops_alert_stage_oldest_age_seconds gauge\nrelayops_alert_stage_oldest_age_seconds{stage=\"received\"} %.3f\nrelayops_alert_stage_oldest_age_seconds{stage=\"normalized\"} %.3f\n# TYPE relayops_alert_groups gauge\nrelayops_alert_groups{state=\"open\"} %d\nrelayops_alert_groups{state=\"firing\"} %d\nrelayops_alert_groups{state=\"resolved\"} %d\nrelayops_alert_groups{state=\"inhibited\"} %d\n# TYPE relayops_agent_scheduler gauge\nrelayops_agent_scheduler{state=\"leased\"} %d\nrelayops_agent_scheduler{state=\"degraded\"} %d\nrelayops_agent_scheduler{state=\"critical\"} %d\nrelayops_agent_queue_wait_seconds %.3f\n# TYPE relayops_agent_admission_decisions_total counter\nrelayops_agent_admission_decisions_total{decision=\"admitted\"} %d\nrelayops_agent_admission_decisions_total{decision=\"rejected\"} %d\n# TYPE relayops_db_pool_connections gauge\nrelayops_db_pool_connections{state=\"acquired\"} %d\nrelayops_db_pool_connections{state=\"idle\"} %d\nrelayops_db_pool_connections{state=\"total\"} %d\nrelayops_db_pool_max_connections %d\nrelayops_db_pool_empty_acquire_total %d\nrelayops_db_pool_canceled_acquire_total %d\n", outbox, oldest, agentPending, agentDead, executionPending, executionUnknown, alertReceived, alertNormalized, alertProjected, alertFailed, alertReceivedOldest, alertNormalizedOldest, groupsOpen, groupsFiring, groupsResolved, groupsInhibited, agentLeased, agentDegraded, agentCritical, agentQueueWait, admissionAdmitted, admissionRejected, pool.AcquiredConns(), pool.IdleConns(), pool.TotalConns(), pool.MaxConns(), pool.EmptyAcquireCount(), pool.CanceledAcquireCount()), nil
}
