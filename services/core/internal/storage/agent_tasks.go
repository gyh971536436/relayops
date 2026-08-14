// agent_tasks.go 实现 Agent Task 领取、心跳续租和完成处理。
package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/relayops/relayops/services/core/internal/domain"
	"github.com/relayops/relayops/services/core/internal/scheduler"
)

const maxCheckpointBytes = 1 << 20

const agentTaskColumns = `id,agent_run_id,tenant_id,incident_id,severity,priority,task_type,status,input_json,current_stage,
	attempt,max_attempts,available_at,lease_owner,lease_until,fencing_token,degradation_level,heartbeat_at,last_error,
	created_at,updated_at,finished_at,deadline_at`

func scanAgentTask(row pgx.Row) (domain.AgentTask, error) {
	var task domain.AgentTask
	err := row.Scan(&task.ID, &task.AgentRunID, &task.TenantID, &task.IncidentID, &task.Severity, &task.Priority,
		&task.TaskType, &task.Status, &task.Input, &task.CurrentStage, &task.Attempt, &task.MaxAttempts,
		&task.AvailableAt, &task.LeaseOwner, &task.LeaseUntil, &task.FencingToken, &task.Degradation,
		&task.HeartbeatAt, &task.LastError, &task.CreatedAt, &task.UpdatedAt,
		&task.FinishedAt, &task.DeadlineAt)
	return task, err
}

func scanCheckpoint(row pgx.Row) (domain.AgentCheckpoint, error) {
	var checkpoint domain.AgentCheckpoint
	err := row.Scan(&checkpoint.ID, &checkpoint.AgentRunID, &checkpoint.TaskID, &checkpoint.Sequence,
		&checkpoint.Stage, &checkpoint.GraphVersion, &checkpoint.SkillID, &checkpoint.SkillVersion,
		&checkpoint.ManifestSHA256, &checkpoint.State, &checkpoint.StateSHA256, &checkpoint.CreatedAt)
	return checkpoint, err
}

func validLeaseSeconds(value int) int {
	if value < 5 || value > 300 {
		return 30
	}
	return value
}

func (s *Store) ClaimAgentTask(ctx context.Context, input domain.AgentTaskClaimInput) (domain.AgentTaskLease, error) {
	if strings.TrimSpace(input.WorkerID) == "" || len(input.WorkerID) > 200 {
		return domain.AgentTaskLease{}, domain.ErrInvalid
	}
	lease := validLeaseSeconds(input.LeaseSeconds)
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.AgentTaskLease{}, err
	}
	defer tx.Rollback(ctx)
	policy := scheduler.Normalize(scheduler.Policy{
		GlobalActive: s.agentScheduler.GlobalActive, TenantActive: s.agentScheduler.TenantActive,
		GlobalQueue: s.agentScheduler.GlobalQueue, TenantQueue: s.agentScheduler.TenantQueue,
		AgingInterval: s.agentScheduler.AgingInterval,
	})
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('relayops-agent-scheduler'))`); err != nil {
		return domain.AgentTaskLease{}, err
	}
	_, _ = tx.Exec(ctx, `UPDATE agent_tasks SET status='DEAD',last_error='lease expired after max attempts',
		lease_owner=NULL,lease_until=NULL,heartbeat_at=NULL,finished_at=now(),updated_at=now()
		WHERE status='LEASED' AND lease_until<now() AND attempt>=max_attempts`)
	var active int
	if err = tx.QueryRow(ctx, `SELECT count(*) FROM agent_tasks WHERE status='LEASED' AND lease_until>now()`).Scan(&active); err != nil {
		return domain.AgentTaskLease{}, err
	}
	if active >= policy.GlobalActive {
		return domain.AgentTaskLease{}, domain.ErrNotFound
	}
	level := "NORMAL"
	if active*100 >= policy.GlobalActive*90 {
		level = "CRITICAL"
	} else if active*100 >= policy.GlobalActive*70 {
		level = "DEGRADED"
	}
	row := tx.QueryRow(ctx, `WITH eligible AS (
		SELECT t.id,t.tenant_id,t.created_at,
			t.priority-FLOOR(EXTRACT(EPOCH FROM (now()-t.created_at))/$3)::int AS effective_priority,
			ROW_NUMBER() OVER(PARTITION BY t.tenant_id ORDER BY t.priority,t.available_at,t.created_at,t.id) AS tenant_rank
		FROM agent_tasks t
		WHERE ((t.status='PENDING' AND t.available_at<=now()) OR (t.status='LEASED' AND t.lease_until<now()))
		  AND t.deadline_at>now() AND t.attempt<t.max_attempts
		  AND (SELECT count(*) FROM agent_tasks a WHERE a.tenant_id=t.tenant_id AND a.status='LEASED' AND a.lease_until>now())<$4
	), candidate AS (
		SELECT e.id,e.tenant_id FROM eligible e LEFT JOIN agent_scheduler_tenants s ON s.tenant_id=e.tenant_id
		WHERE e.tenant_rank=1 ORDER BY e.effective_priority,COALESCE(s.virtual_runtime,0),e.created_at,e.id LIMIT 1
	), leased AS (
		UPDATE agent_tasks t SET status='LEASED',lease_owner=$1,lease_until=now()+make_interval(secs=>$2),
			heartbeat_at=now(),attempt=t.attempt+1,fencing_token=t.fencing_token+1,degradation_level=$5,updated_at=now()
		FROM candidate c WHERE t.id=c.id RETURNING t.*
	)
	SELECT `+agentTaskColumns+` FROM leased`, input.WorkerID, lease, policy.AgingInterval.Seconds(), policy.TenantActive, level)
	task, err := scanAgentTask(row)
	if err != nil {
		return domain.AgentTaskLease{}, translate(err)
	}
	_, err = tx.Exec(ctx, `INSERT INTO agent_scheduler_tenants(tenant_id,virtual_runtime,last_dispatched_at)
		VALUES($1,1,now()) ON CONFLICT(tenant_id) DO UPDATE SET
		virtual_runtime=agent_scheduler_tenants.virtual_runtime+(1/agent_scheduler_tenants.weight),last_dispatched_at=now(),updated_at=now()`, task.TenantID)
	if err != nil {
		return domain.AgentTaskLease{}, err
	}

	var checkpoint *domain.AgentCheckpoint
	latest, checkpointErr := scanCheckpoint(tx.QueryRow(ctx, `SELECT id,agent_run_id,task_id,sequence,stage,graph_version,
		skill_id,skill_version,manifest_sha256,state_json,state_sha256,created_at FROM agent_checkpoints
		WHERE task_id=$1 ORDER BY sequence DESC LIMIT 1`, task.ID))
	if checkpointErr == nil {
		checkpoint = &latest
	} else if checkpointErr != pgx.ErrNoRows {
		return domain.AgentTaskLease{}, checkpointErr
	}
	if err = tx.Commit(ctx); err != nil {
		return domain.AgentTaskLease{}, err
	}
	return domain.AgentTaskLease{Task: task, Checkpoint: checkpoint}, nil
}

func (s *Store) HeartbeatAgentTask(ctx context.Context, taskID string, input domain.AgentTaskHeartbeatInput) (domain.AgentTask, error) {
	if taskID == "" || strings.TrimSpace(input.WorkerID) == "" || input.FencingToken < 1 {
		return domain.AgentTask{}, domain.ErrInvalid
	}
	lease := validLeaseSeconds(input.LeaseSeconds)
	return scanAgentTask(s.pool.QueryRow(ctx, `UPDATE agent_tasks t SET
		lease_until=now()+make_interval(secs=>$3),heartbeat_at=now(),updated_at=now()
		WHERE t.id=$1 AND t.lease_owner=$2 AND t.fencing_token=$4 AND t.status='LEASED'
		AND t.lease_until>now()
		RETURNING `+agentTaskColumns, taskID, input.WorkerID, lease, input.FencingToken))
}

func canonicalState(raw json.RawMessage) (json.RawMessage, string, error) {
	if len(raw) == 0 || len(raw) > maxCheckpointBytes || !json.Valid(raw) {
		return nil, "", domain.ErrInvalid
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, raw); err != nil {
		return nil, "", domain.ErrInvalid
	}
	value := compact.Bytes()
	sum := sha256.Sum256(value)
	return append(json.RawMessage(nil), value...), hex.EncodeToString(sum[:]), nil
}

func validCheckpointStage(stage string) bool {
	switch stage {
	case "PLAN", "INVESTIGATE", "AGGREGATE", "DIAGNOSE", "COMPLETE", "VERIFY":
		return true
	default:
		return false
	}
}

func (s *Store) SaveAgentCheckpoint(ctx context.Context, taskID string, input domain.AgentCheckpointInput) (domain.AgentCheckpoint, bool, error) {
	input.Stage = strings.ToUpper(strings.TrimSpace(input.Stage))
	input.GraphVersion = strings.TrimSpace(input.GraphVersion)
	if taskID == "" || strings.TrimSpace(input.WorkerID) == "" || input.FencingToken < 1 || !validCheckpointStage(input.Stage) || input.GraphVersion == "" {
		return domain.AgentCheckpoint{}, false, domain.ErrInvalid
	}
	state, stateHash, err := canonicalState(input.State)
	if err != nil {
		return domain.AgentCheckpoint{}, false, err
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.AgentCheckpoint{}, false, err
	}
	defer tx.Rollback(ctx)
	var runID string
	if err = tx.QueryRow(ctx, `SELECT agent_run_id FROM agent_tasks WHERE id=$1 AND status='LEASED'
		AND lease_owner=$2 AND fencing_token=$3 AND lease_until>now() FOR UPDATE`, taskID, input.WorkerID, input.FencingToken).Scan(&runID); err != nil {
		return domain.AgentCheckpoint{}, false, translate(err)
	}
	existing, existingErr := scanCheckpoint(tx.QueryRow(ctx, `SELECT id,agent_run_id,task_id,sequence,stage,graph_version,
		skill_id,skill_version,manifest_sha256,state_json,state_sha256,created_at FROM agent_checkpoints WHERE task_id=$1 AND stage=$2`, taskID, input.Stage))
	if existingErr == nil {
		if existing.StateSHA256 != stateHash {
			return domain.AgentCheckpoint{}, false, domain.ErrConflict
		}
		if err = tx.Commit(ctx); err != nil {
			return domain.AgentCheckpoint{}, false, err
		}
		return existing, false, nil
	}
	if existingErr != pgx.ErrNoRows {
		return domain.AgentCheckpoint{}, false, existingErr
	}
	var sequence int64
	if err = tx.QueryRow(ctx, `SELECT COALESCE(max(sequence),0)+1 FROM agent_checkpoints WHERE task_id=$1`, taskID).Scan(&sequence); err != nil {
		return domain.AgentCheckpoint{}, false, err
	}
	checkpoint, err := scanCheckpoint(tx.QueryRow(ctx, `INSERT INTO agent_checkpoints
		(agent_run_id,task_id,sequence,stage,graph_version,skill_id,skill_version,manifest_sha256,state_json,state_sha256)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
		RETURNING id,agent_run_id,task_id,sequence,stage,graph_version,skill_id,skill_version,manifest_sha256,state_json,state_sha256,created_at`,
		runID, taskID, sequence, input.Stage, input.GraphVersion, input.SkillID, input.SkillVersion, input.ManifestSHA256, state, stateHash))
	if err != nil {
		return domain.AgentCheckpoint{}, false, translate(err)
	}
	if _, err = tx.Exec(ctx, `UPDATE agent_tasks SET current_stage=$2,updated_at=now() WHERE id=$1`, taskID, input.Stage); err != nil {
		return domain.AgentCheckpoint{}, false, err
	}
	if err = tx.Commit(ctx); err != nil {
		return domain.AgentCheckpoint{}, false, err
	}
	return checkpoint, true, nil
}

func (s *Store) CompleteAgentTask(ctx context.Context, taskID string, input domain.AgentTaskCompleteInput) error {
	if taskID == "" || strings.TrimSpace(input.WorkerID) == "" || input.FencingToken < 1 {
		return domain.ErrInvalid
	}
	tag, err := s.pool.Exec(ctx, `UPDATE agent_tasks SET status='SUCCEEDED',current_stage='COMPLETE',
		lease_owner=NULL,lease_until=NULL,heartbeat_at=NULL,finished_at=now(),updated_at=now()
		WHERE id=$1 AND status='LEASED' AND lease_owner=$2 AND fencing_token=$3 AND lease_until>now()`, taskID, input.WorkerID, input.FencingToken)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return domain.ErrConflict
	}
	return nil
}

func (s *Store) FailAgentTask(ctx context.Context, taskID string, input domain.AgentTaskFailInput) (*domain.RoomEvent, error) {
	input.Error = strings.TrimSpace(input.Error)
	if taskID == "" || strings.TrimSpace(input.WorkerID) == "" || input.FencingToken < 1 || input.Error == "" {
		return nil, domain.ErrInvalid
	}
	if len(input.Error) > 2000 {
		input.Error = input.Error[:2000]
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	var runID, taskType string
	var attempt, maxAttempts int
	if err = tx.QueryRow(ctx, `SELECT agent_run_id,task_type,attempt,max_attempts FROM agent_tasks
		WHERE id=$1 AND status='LEASED' AND lease_owner=$2 AND fencing_token=$3 AND lease_until>now() FOR UPDATE`, taskID, input.WorkerID, input.FencingToken).
		Scan(&runID, &taskType, &attempt, &maxAttempts); err != nil {
		return nil, translate(err)
	}
	if input.Retryable && attempt < maxAttempts {
		_, err = tx.Exec(ctx, `UPDATE agent_tasks SET status='PENDING',available_at=now()+interval '2 seconds',
			lease_owner=NULL,lease_until=NULL,heartbeat_at=NULL,last_error=$2,updated_at=now() WHERE id=$1`, taskID, input.Error)
		if err == nil {
			err = tx.Commit(ctx)
		}
		return nil, err
	}
	if _, err = tx.Exec(ctx, `UPDATE agent_tasks SET status='DEAD',lease_owner=NULL,lease_until=NULL,
		heartbeat_at=NULL,last_error=$2,finished_at=now(),updated_at=now() WHERE id=$1`, taskID, input.Error); err != nil {
		return nil, err
	}
	runStatus := "FAILED"
	if taskType == "VERIFICATION" {
		runStatus = "PARTIAL"
	}
	var roomID string
	if err = tx.QueryRow(ctx, `UPDATE agent_runs ar SET status=$2,current_step='failed',error_message=$3,
		finished_at=now(),updated_at=now() FROM rooms r WHERE ar.id=$1 AND r.incident_id=ar.incident_id RETURNING r.id`,
		runID, runStatus, input.Error).Scan(&roomID); err != nil {
		return nil, translate(err)
	}
	payload, _ := json.Marshal(map[string]any{"run_id": runID, "task_id": taskID, "status": runStatus, "error": input.Error})
	event, err := appendEventTx(ctx, tx, roomID, "agent.run.failed", "AGENT", nil, nil, payload)
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return &event, nil
}

func (s *Store) CancelAgentRun(ctx context.Context, userID, runID string) (domain.RoomEvent, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.RoomEvent{}, err
	}
	defer tx.Rollback(ctx)
	var roomID, status string
	if err = tx.QueryRow(ctx, `SELECT r.id,ar.status FROM agent_runs ar JOIN rooms r ON r.incident_id=ar.incident_id
		JOIN incident_participants p ON p.incident_id=ar.incident_id WHERE ar.id=$1 AND p.user_id=$2
		AND p.role IN('COMMANDER','RESPONDER') FOR UPDATE OF ar`, runID, userID).
		Scan(&roomID, &status); err != nil {
		return domain.RoomEvent{}, translate(err)
	}
	switch status {
	case "PENDING", "RUNNING":
	default:
		return domain.RoomEvent{}, domain.ErrConflict
	}
	if _, err = tx.Exec(ctx, `UPDATE agent_runs SET status='CANCELLED',current_step='cancelled',finished_at=now(),updated_at=now() WHERE id=$1`, runID); err != nil {
		return domain.RoomEvent{}, err
	}
	if _, err = tx.Exec(ctx, `UPDATE agent_tasks SET status='CANCELLED',lease_owner=NULL,lease_until=NULL,
		heartbeat_at=NULL,finished_at=now(),updated_at=now() WHERE agent_run_id=$1 AND status IN ('PENDING','LEASED')`, runID); err != nil {
		return domain.RoomEvent{}, err
	}
	payload, _ := json.Marshal(map[string]any{"run_id": runID, "status": "CANCELLED"})
	actor := userID
	event, err := appendEventTx(ctx, tx, roomID, "agent.run.cancelled", "USER", &actor, nil, payload)
	if err != nil {
		return domain.RoomEvent{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return domain.RoomEvent{}, err
	}
	return event, nil
}

func agentTaskInput(run domain.AgentRun, incident domain.Incident, labels json.RawMessage, traceID, degradation string) json.RawMessage {
	var labelMap map[string]string
	if json.Unmarshal(labels, &labelMap) != nil {
		labelMap = map[string]string{}
	}
	body, _ := json.Marshal(map[string]any{
		"run_id":            run.ID,
		"trace_id":          traceID,
		"degradation_level": degradation,
		"incident": map[string]any{
			"incident_id": incident.ID, "room_id": incident.RoomID, "title": incident.Title,
			"severity": incident.Severity, "service_name": incident.ServiceName, "environment": incident.Environment,
			"labels": labelMap, "fault_type": labelMap["fault_type"],
		},
		"limits": map[string]any{
			"deadline_seconds": max(3, int(time.Until(run.DeadlineAt).Seconds())),
			"max_tool_calls":   run.StepBudget, "token_budget": run.TokenBudget,
		},
	})
	return body
}
