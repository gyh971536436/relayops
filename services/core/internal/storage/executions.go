// executions.go 是审批后副作用执行的 PostgreSQL 状态机，包含 Lease、重试、最终失败和 UNKNOWN_OUTCOME 对账。
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/relayops/relayops/services/core/internal/domain"
)

// executionBackoff 按尝试次数计算指数退避（上限 32 秒）。可重试失败与 UNKNOWN_OUTCOME 重入队用它避免打满执行器。
func executionBackoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	if attempt > 6 {
		attempt = 6
	}
	return time.Second * time.Duration(1<<uint(attempt-1))
}

// scanExecutionTask 将查询行映射为 ExecutionTask（含 ToolCall 请求）。领取、列表与对账路径共用它。
func scanExecutionTask(row pgx.Row) (domain.ExecutionTask, error) {
	var v domain.ExecutionTask
	err := row.Scan(&v.ID, &v.ToolCallID, &v.Status, &v.Attempt, &v.MaxAttempts, &v.LeaseOwner, &v.LeaseUntil, &v.AvailableAt, &v.LastError, &v.CreatedAt, &v.UpdatedAt, &v.FinishedAt, &v.Request.ToolCallID, &v.Request.ToolName, &v.Request.Arguments, &v.Request.IdempotencyKey)
	return v, err
}
// ClaimExecutionTask 用 SKIP LOCKED 领取一条执行任务并写入租约与 attempt 记录。Executor Worker 靠它拿到审批后的副作用调用。
func (s *Store) ClaimExecutionTask(ctx context.Context, worker string, lease time.Duration) (domain.ExecutionTask, error) {
	if worker == "" {
		return domain.ExecutionTask{}, domain.ErrInvalid
	}
	if lease < 5*time.Second {
		lease = 30 * time.Second
	}
	row := s.pool.QueryRow(ctx, `WITH candidate AS(SELECT et.id FROM execution_tasks et JOIN tool_calls tc ON tc.id=et.tool_call_id JOIN incidents i ON i.id=tc.incident_id WHERE ((et.status IN('PENDING','FAILED_RETRYABLE') AND et.available_at<=now())OR(et.status='LEASED' AND et.lease_until<now()))AND et.attempt<et.max_attempts AND i.status NOT IN('CLOSED','RESOLVED') ORDER BY et.available_at FOR UPDATE OF et SKIP LOCKED LIMIT 1),leased AS(UPDATE execution_tasks et SET status='LEASED',lease_owner=$1,lease_until=now()+$2::interval,attempt=attempt+1,updated_at=now() FROM candidate c WHERE et.id=c.id RETURNING et.*)SELECT et.id,et.tool_call_id,et.status,et.attempt,et.max_attempts,et.lease_owner,et.lease_until,et.available_at,et.last_error,et.created_at,et.updated_at,et.finished_at,tc.id,tc.tool_name,tc.arguments_json,tc.idempotency_key FROM leased et JOIN tool_calls tc ON tc.id=et.tool_call_id`, worker, lease.String())
	v, err := scanExecutionTask(row)
	if err != nil {
		return v, translate(err)
	}
	body, _ := json.Marshal(v.Request)
	sum := sha256.Sum256(body)
	attemptOwner := fmt.Sprintf("%s#%d", worker, v.Attempt)
	_, err = s.pool.Exec(ctx, `INSERT INTO execution_attempts(task_id,tool_call_id,idempotency_key,request_sha256,executor_instance,status)VALUES($1,$2,$3,$4,$5,'RUNNING') ON CONFLICT DO NOTHING`, v.ID, v.ToolCallID, v.Request.IdempotencyKey, hex.EncodeToString(sum[:]), attemptOwner)
	return v, err
}

// ReapExpiredExecutionTasks 关闭最终 Worker Lease 已过期的任务；否则最后一次尝试崩溃后，
// 任务会因不再满足领取条件而永久停留在 Lease 状态。
func (s *Store) ReapExpiredExecutionTasks(ctx context.Context, limit int) ([]domain.RoomEvent, error) {
	if limit < 1 || limit > 100 {
		limit = 20
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	type expiredTask struct {
		id, toolID, runID, roomID string
		attempt                   int
	}
	rows, err := tx.Query(ctx, `SELECT et.id,et.tool_call_id,tc.agent_run_id,r.id,et.attempt
		FROM execution_tasks et
		JOIN tool_calls tc ON tc.id=et.tool_call_id
		JOIN rooms r ON r.incident_id=tc.incident_id
		WHERE et.status='LEASED' AND et.lease_until<now() AND et.attempt>=et.max_attempts
		ORDER BY et.lease_until FOR UPDATE OF et SKIP LOCKED LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	var expired []expiredTask
	for rows.Next() {
		var item expiredTask
		if err = rows.Scan(&item.id, &item.toolID, &item.runID, &item.roomID, &item.attempt); err != nil {
			rows.Close()
			return nil, err
		}
		expired = append(expired, item)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	events := make([]domain.RoomEvent, 0, len(expired))
	for _, item := range expired {
		message := "worker lease expired after maximum attempts"
		if _, err = tx.Exec(ctx, `UPDATE execution_tasks SET status='DEAD',lease_owner=NULL,lease_until=NULL,last_error=$2,finished_at=now(),updated_at=now() WHERE id=$1`, item.id, message); err != nil {
			return nil, err
		}
		if _, err = tx.Exec(ctx, `UPDATE tool_calls SET status='FAILED_FINAL',error_code=$2,finished_at=now(),updated_at=now() WHERE id=$1`, item.toolID, message); err != nil {
			return nil, err
		}
		if _, err = tx.Exec(ctx, `UPDATE agent_runs SET status='PARTIAL',current_step='execution_dead',error_message=$2,finished_at=now(),updated_at=now() WHERE id=$1`, item.runID, message); err != nil {
			return nil, err
		}
		_, _ = tx.Exec(ctx, `UPDATE execution_attempts SET status='DEAD',finished_at=now() WHERE task_id=$1 AND finished_at IS NULL`, item.id)
		payload, _ := json.Marshal(map[string]any{"execution_task_id": item.id, "tool_call_id": item.toolID, "attempt": item.attempt, "status": "DEAD", "reason": message})
		traceID := runTraceID(item.runID)
		_ = tx.QueryRow(ctx, `SELECT trace_id FROM agent_trace_events WHERE agent_run_id=$1 ORDER BY occurred_at LIMIT 1`, item.runID).Scan(&traceID)
		if _, _, err = recordTraceTx(ctx, tx, domain.TraceEventInput{TraceID: traceID, RunID: item.runID, EventKey: fmt.Sprintf("execution.%s.%d.DEAD", item.id, item.attempt), EventType: "EXECUTION", Status: "DEAD", Attributes: payload}); err != nil {
			return nil, err
		}
		event, appendErr := appendEventTx(ctx, tx, item.roomID, "execution.dead", "SYSTEM", nil, nil, payload)
		if appendErr != nil {
			return nil, appendErr
		}
		events = append(events, event)
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return events, nil
}

// CompleteExecutionTask 按执行结果推进任务：成功则排队 VERIFICATION，可重试则退避入队，最终失败则把 Run 标 PARTIAL。房间与 Trace 同步记录执行结局。
func (s *Store) CompleteExecutionTask(ctx context.Context, worker, taskID string, outcome domain.ExecutionOutcome) (*domain.RoomEvent, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	var toolID, runID, roomID string
	var attempt, maxAttempts int
	err = tx.QueryRow(ctx, `SELECT et.tool_call_id,tc.agent_run_id,r.id,et.attempt,et.max_attempts FROM execution_tasks et JOIN tool_calls tc ON tc.id=et.tool_call_id JOIN rooms r ON r.incident_id=tc.incident_id WHERE et.id=$1 AND et.status='LEASED' AND et.lease_owner=$2 AND et.lease_until>now() FOR UPDATE OF et`, taskID, worker).Scan(&toolID, &runID, &roomID, &attempt, &maxAttempts)
	if err != nil {
		return nil, translate(err)
	}
	status := "SUCCEEDED"
	toolStatus := "SUCCEEDED"
	finished := true
	if outcome.Unknown {
		status = "UNKNOWN_OUTCOME"
		toolStatus = status
		finished = false
	} else if outcome.Error != "" && outcome.Retryable && attempt < maxAttempts {
		status = "FAILED_RETRYABLE"
		toolStatus = status
		finished = false
	} else if outcome.Error != "" {
		status = "FAILED_FINAL"
		toolStatus = status
	}
	result, _ := json.Marshal(outcome.Result)
	delay := executionBackoff(attempt)
	_, err = tx.Exec(ctx, `UPDATE execution_tasks SET status=$3,lease_owner=NULL,lease_until=NULL,last_error=NULLIF($4,''),available_at=CASE WHEN $5 THEN available_at ELSE now()+$6::interval END,finished_at=CASE WHEN $5 THEN now() ELSE NULL END,updated_at=now() WHERE id=$1 AND lease_owner=$2`, taskID, worker, status, outcome.Error, finished, delay.String())
	if err != nil {
		return nil, err
	}
	_, err = tx.Exec(ctx, `UPDATE tool_calls SET status=$2,result_json=$3,error_code=NULLIF($4,''),finished_at=CASE WHEN $5 THEN now() ELSE NULL END,updated_at=now() WHERE id=$1`, toolID, toolStatus, result, outcome.Error, finished)
	if err != nil {
		return nil, err
	}
	_, _ = tx.Exec(ctx, `UPDATE execution_attempts SET status=$2,response_summary_json=$3,finished_at=now() WHERE task_id=$1 AND finished_at IS NULL`, taskID, status, result)
	if status == "SUCCEEDED" {
		_, err = tx.Exec(ctx, `UPDATE agent_runs SET status='VERIFYING',current_step='verify',updated_at=now() WHERE id=$1`, runID)
		if err == nil {
			var incidentID, title, severity, service, environment string
			err = tx.QueryRow(ctx, `SELECT i.id,i.title,i.severity,i.service_name,i.environment FROM agent_runs ar JOIN incidents i ON i.id=ar.incident_id WHERE ar.id=$1`, runID).Scan(&incidentID, &title, &severity, &service, &environment)
			if err == nil {
				traceID := runTraceID(runID)
				_ = tx.QueryRow(ctx, `SELECT trace_id FROM agent_trace_events WHERE agent_run_id=$1 ORDER BY occurred_at LIMIT 1`, runID).Scan(&traceID)
				input, _ := json.Marshal(map[string]any{"run_id": runID, "trace_id": traceID, "tool_call_id": toolID, "incident": map[string]any{"incident_id": incidentID, "room_id": roomID, "title": title, "severity": severity, "service_name": service, "environment": environment}})
				_, err = tx.Exec(ctx, `INSERT INTO agent_tasks(
					agent_run_id,tenant_id,incident_id,severity,priority,task_type,input_json,max_attempts,deadline_at)
				SELECT $1,COALESCE((SELECT tenant_id FROM incident_assignments WHERE incident_id=i.id),'default'),
					i.id,i.severity,10,'VERIFICATION',$2,3,now()+interval '30 seconds'
				FROM agent_runs ar JOIN incidents i ON i.id=ar.incident_id WHERE ar.id=$1 ON CONFLICT DO NOTHING`, runID, input)
			}
		}
	} else if status == "FAILED_FINAL" {
		_, err = tx.Exec(ctx, `UPDATE agent_runs SET status='PARTIAL',current_step='execution_failed',error_message=$2,finished_at=now(),updated_at=now()WHERE id=$1`, runID, outcome.Error)
	}
	if err != nil {
		return nil, err
	}
	payload, _ := json.Marshal(map[string]any{"tool_call_id": toolID, "execution_task_id": taskID, "status": status})
	eventType := "execution.completed"
	if status == "UNKNOWN_OUTCOME" {
		eventType = "execution.unknown"
	} else if status == "FAILED_RETRYABLE" {
		eventType = "execution.retry_scheduled"
	}
	traceID := runTraceID(runID)
	_ = tx.QueryRow(ctx, `SELECT trace_id FROM agent_trace_events WHERE agent_run_id=$1 ORDER BY occurred_at LIMIT 1`, runID).Scan(&traceID)
	_, _, err = recordTraceTx(ctx, tx, domain.TraceEventInput{TraceID: traceID, RunID: runID, EventKey: fmt.Sprintf("execution.%s.%d.%s", taskID, attempt, status), EventType: "EXECUTION", Status: status, Attributes: payload})
	if err != nil {
		return nil, err
	}
	event, err := appendEventTx(ctx, tx, roomID, eventType, "SYSTEM", nil, nil, payload)
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return &event, nil
}

// ListUnknownExecutions 列出到期的 UNKNOWN_OUTCOME 任务。对账 Worker 用它查询目标系统是否已产生副作用。
func (s *Store) ListUnknownExecutions(ctx context.Context, limit int) ([]domain.ExecutionTask, error) {
	if limit < 1 || limit > 100 {
		limit = 20
	}
	rows, err := s.pool.Query(ctx, `SELECT et.id,et.tool_call_id,et.status,et.attempt,et.max_attempts,et.lease_owner,et.lease_until,et.available_at,et.last_error,et.created_at,et.updated_at,et.finished_at,tc.id,tc.tool_name,tc.arguments_json,tc.idempotency_key FROM execution_tasks et JOIN tool_calls tc ON tc.id=et.tool_call_id WHERE et.status='UNKNOWN_OUTCOME' AND et.available_at<=now() ORDER BY et.updated_at LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []domain.ExecutionTask
	for rows.Next() {
		v, e := scanExecutionTask(rows)
		if e != nil {
			return nil, e
		}
		result = append(result, v)
	}
	return result, rows.Err()
}

// DeferUnknownExecution 推迟 UNKNOWN_OUTCOME 任务的下次对账时间。目标查询暂时不可用时用它避免忙等。
func (s *Store) DeferUnknownExecution(ctx context.Context, taskID string, delay time.Duration, cause error) error {
	if delay < time.Second {
		delay = 5 * time.Second
	}
	message := "reconciliation temporarily unavailable"
	if cause != nil {
		message = cause.Error()
	}
	_, err := s.pool.Exec(ctx, `UPDATE execution_tasks SET available_at=now()+$2::interval,last_error=$3,updated_at=now()
		WHERE id=$1 AND status='UNKNOWN_OUTCOME'`, taskID, delay.String(), message)
	return err
}

// ResolveUnknownExecution 若对账找到结果则完成任务，否则安全重入队。对账 Worker 用它把不确定执行收敛为成功、重试或最终失败。
func (s *Store) ResolveUnknownExecution(ctx context.Context, taskID string, result domain.ExecuteToolResult, found bool) (*domain.RoomEvent, error) {
	if !found {
		return s.RequeueUnknownExecution(ctx, taskID)
	}
	worker := "reconciler-" + uuid.NewString()
	tag, err := s.pool.Exec(ctx, `UPDATE execution_tasks SET status='LEASED',lease_owner=$2,lease_until=now()+interval '30 seconds' WHERE id=$1 AND status='UNKNOWN_OUTCOME'`, taskID, worker)
	if err != nil || tag.RowsAffected() != 1 {
		return nil, domain.ErrConflict
	}
	return s.CompleteExecutionTask(ctx, worker, taskID, domain.ExecutionOutcome{Result: result})
}

// RequeueUnknownExecution 将已确认“未找到”的查询结果转换为安全重试；目标服务也持有幂等键，
// 因此第一次延迟完成和重试不会重复产生副作用。
func (s *Store) RequeueUnknownExecution(ctx context.Context, taskID string) (*domain.RoomEvent, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	var toolID, runID, roomID string
	var attempt, maxAttempts int
	err = tx.QueryRow(ctx, `SELECT et.tool_call_id,tc.agent_run_id,r.id,et.attempt,et.max_attempts
		FROM execution_tasks et JOIN tool_calls tc ON tc.id=et.tool_call_id JOIN rooms r ON r.incident_id=tc.incident_id
		WHERE et.id=$1 AND et.status='UNKNOWN_OUTCOME' AND et.available_at<=now() FOR UPDATE OF et`, taskID).
		Scan(&toolID, &runID, &roomID, &attempt, &maxAttempts)
	if err != nil {
		return nil, translate(err)
	}
	status, toolStatus, eventType := "FAILED_RETRYABLE", "FAILED_RETRYABLE", "execution.retry_scheduled"
	message := "executor and target report no execution result"
	if attempt >= maxAttempts {
		status, toolStatus, eventType = "FAILED_FINAL", "FAILED_FINAL", "execution.failed"
	}
	delay := executionBackoff(attempt)
	finished := status == "FAILED_FINAL"
	_, err = tx.Exec(ctx, `UPDATE execution_tasks SET status=$2,last_error=$3,available_at=now()+$4::interval,
		finished_at=CASE WHEN $5 THEN now() ELSE NULL END,updated_at=now() WHERE id=$1`, taskID, status, message, delay.String(), finished)
	if err == nil {
		_, err = tx.Exec(ctx, `UPDATE tool_calls SET status=$2,error_code=$3,finished_at=CASE WHEN $4 THEN now() ELSE NULL END,updated_at=now() WHERE id=$1`, toolID, toolStatus, message, finished)
	}
	if err == nil && finished {
		_, err = tx.Exec(ctx, `UPDATE agent_runs SET status='PARTIAL',current_step='execution_failed',error_message=$2,finished_at=now(),updated_at=now() WHERE id=$1`, runID, message)
	}
	if err != nil {
		return nil, err
	}
	payload, _ := json.Marshal(map[string]any{"execution_task_id": taskID, "tool_call_id": toolID, "attempt": attempt, "status": status, "reason": message, "retry_after_seconds": delay.Seconds()})
	traceID := runTraceID(runID)
	_ = tx.QueryRow(ctx, `SELECT trace_id FROM agent_trace_events WHERE agent_run_id=$1 ORDER BY occurred_at LIMIT 1`, runID).Scan(&traceID)
	_, _, err = recordTraceTx(ctx, tx, domain.TraceEventInput{TraceID: traceID, RunID: runID, EventKey: fmt.Sprintf("execution.%s.%d.%s", taskID, attempt, status), EventType: "EXECUTION", Status: status, Attributes: payload})
	if err != nil {
		return nil, err
	}
	event, err := appendEventTx(ctx, tx, roomID, eventType, "SYSTEM", nil, nil, payload)
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return &event, nil
}
