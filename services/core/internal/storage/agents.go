// agents.go 持久化 Agent Run、Step、诊断和回调状态。
package storage

import (
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/relayops/relayops/services/core/internal/domain"
	"github.com/relayops/relayops/services/core/internal/scheduler"
)

// CreateAgentRun 在准入通过后创建 Agent Run 与 INVESTIGATION 任务，并写入房间/Trace。Commander/Responder 用它启动对当前 Incident 的自动调查。
func (s *Store) CreateAgentRun(ctx context.Context, userID, incidentID string, deadline time.Duration) (domain.AgentRun, domain.Incident, domain.RoomEvent, error) {
	if deadline < 3*time.Second || deadline > 5*time.Minute {
		deadline = 30 * time.Second
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.AgentRun{}, domain.Incident{}, domain.RoomEvent{}, err
	}
	defer tx.Rollback(ctx)
	var incident domain.Incident
	err = tx.QueryRow(ctx, `SELECT i.id,r.id,i.title,i.severity,i.status,i.service_name,i.environment,
		i.alert_fingerprint,i.commander_id,i.version,r.last_seq,i.started_at,i.resolved_at,i.created_at,i.updated_at
		FROM incidents i JOIN rooms r ON r.incident_id=i.id JOIN incident_participants p ON p.incident_id=i.id
		WHERE i.id=$1 AND p.user_id=$2 AND p.role IN('COMMANDER','RESPONDER') FOR UPDATE OF i`, incidentID, userID).Scan(
		&incident.ID, &incident.RoomID, &incident.Title, &incident.Severity, &incident.Status, &incident.ServiceName, &incident.Environment,
		&incident.AlertFingerprint, &incident.CommanderID, &incident.Version, &incident.LastSeq, &incident.StartedAt, &incident.ResolvedAt, &incident.CreatedAt, &incident.UpdatedAt)
	if err != nil {
		return domain.AgentRun{}, domain.Incident{}, domain.RoomEvent{}, translate(err)
	}
	if incident.Status == "CLOSED" || incident.Status == "RESOLVED" {
		return domain.AgentRun{}, domain.Incident{}, domain.RoomEvent{}, domain.ErrConflict
	}
	tenantID := "default"
	_ = tx.QueryRow(ctx, `SELECT tenant_id FROM incident_assignments WHERE incident_id=$1`, incident.ID).Scan(&tenantID)
	policy := scheduler.Normalize(scheduler.Policy{
		GlobalActive: s.agentScheduler.GlobalActive, TenantActive: s.agentScheduler.TenantActive,
		GlobalQueue: s.agentScheduler.GlobalQueue, TenantQueue: s.agentScheduler.TenantQueue,
		AgingInterval: s.agentScheduler.AgingInterval,
	})
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('relayops-agent-admission'))`); err != nil {
		return domain.AgentRun{}, domain.Incident{}, domain.RoomEvent{}, err
	}
	var snapshot scheduler.Snapshot
	if err = tx.QueryRow(ctx, `SELECT
		count(*) FILTER(WHERE status='LEASED' AND lease_until>now()),
		count(*) FILTER(WHERE tenant_id=$1 AND status='LEASED' AND lease_until>now()),
		count(*) FILTER(WHERE status IN('PENDING','LEASED')),
		count(*) FILTER(WHERE tenant_id=$1 AND status IN('PENDING','LEASED')) FROM agent_tasks`, tenantID).
		Scan(&snapshot.GlobalActive, &snapshot.TenantActive, &snapshot.GlobalQueued, &snapshot.TenantQueued); err != nil {
		return domain.AgentRun{}, domain.Incident{}, domain.RoomEvent{}, err
	}
	admission := scheduler.Admit(policy, incident.Severity, snapshot)
	decision := "ADMITTED"
	if !admission.Admitted {
		decision = "REJECTED"
	}
	if _, err = tx.Exec(ctx, `INSERT INTO agent_admission_decisions(
		tenant_id,incident_id,severity,decision,overload_level,reason,global_active,tenant_active)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, tenantID, incident.ID, incident.Severity, decision,
		admission.Level, admission.Reason, snapshot.GlobalActive, snapshot.TenantActive); err != nil {
		return domain.AgentRun{}, domain.Incident{}, domain.RoomEvent{}, err
	}
	if !admission.Admitted {
		if err = tx.Commit(ctx); err != nil {
			return domain.AgentRun{}, domain.Incident{}, domain.RoomEvent{}, err
		}
		return domain.AgentRun{}, domain.Incident{}, domain.RoomEvent{}, domain.ErrOverloaded
	}
	var run domain.AgentRun
	runID := uuid.NewString()
	err = tx.QueryRow(ctx, `INSERT INTO agent_runs(id,incident_id,status,current_step,deadline_at)
		VALUES($1,$2,'PENDING','queued',now()+make_interval(secs => $3))
		RETURNING id,incident_id,status,current_step,model,prompt_version,deadline_at,token_budget,step_budget,
		COALESCE(result_json,'{}'::jsonb),error_message,started_at,finished_at,created_at,updated_at`, runID, incidentID, deadline.Seconds()).Scan(
		&run.ID, &run.IncidentID, &run.Status, &run.CurrentStep, &run.Model, &run.PromptVersion, &run.DeadlineAt, &run.TokenBudget, &run.StepBudget,
		&run.Result, &run.ErrorMessage, &run.StartedAt, &run.FinishedAt, &run.CreatedAt, &run.UpdatedAt)
	if err != nil {
		return domain.AgentRun{}, domain.Incident{}, domain.RoomEvent{}, translate(err)
	}
	var alertLabels json.RawMessage
	if labelErr := tx.QueryRow(ctx, `SELECT labels_json FROM alerts WHERE incident_id=$1 ORDER BY updated_at DESC LIMIT 1`, incident.ID).Scan(&alertLabels); labelErr != nil {
		alertLabels = json.RawMessage(`{}`)
	}
	traceID := runTraceID(run.ID)
	_ = tx.QueryRow(ctx, `SELECT COALESCE(trace_id,'') FROM room_events WHERE room_id=$1 AND trace_id IS NOT NULL ORDER BY room_seq LIMIT 1`, incident.RoomID).Scan(&traceID)
	if traceID == "" {
		traceID = runTraceID(run.ID)
	}
	var taskID string
	if err = tx.QueryRow(ctx, `INSERT INTO agent_tasks(
		agent_run_id,tenant_id,incident_id,severity,priority,degradation_level,task_type,input_json,current_stage,max_attempts,deadline_at)
		VALUES($1,$2,$3,$4,$5,$6,'INVESTIGATION',$7,'QUEUED',3,$8) RETURNING id`, run.ID, tenantID,
		incident.ID, incident.Severity, scheduler.BasePriority(incident.Severity), admission.Level,
		agentTaskInput(run, incident, alertLabels, traceID, admission.Level), run.DeadlineAt).Scan(&taskID); err != nil {
		return domain.AgentRun{}, domain.Incident{}, domain.RoomEvent{}, translate(err)
	}
	attributes, _ := json.Marshal(map[string]any{"status": "PENDING", "task_id": taskID})
	_, _, err = recordTraceTx(ctx, tx, domain.TraceEventInput{TraceID: traceID, RunID: run.ID, TaskID: &taskID, EventKey: "run.started", EventType: "RUN_STARTED", Status: "PENDING", Attributes: attributes})
	if err != nil {
		return domain.AgentRun{}, domain.Incident{}, domain.RoomEvent{}, err
	}
	payload, _ := json.Marshal(map[string]any{"run_id": run.ID, "status": run.Status, "agents": []string{"metrics", "logs", "deploy", "runbook"}})
	event, err := appendEventTx(ctx, tx, incident.RoomID, "agent.run.started", "AGENT", nil, nil, payload)
	if err != nil {
		return domain.AgentRun{}, domain.Incident{}, domain.RoomEvent{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return domain.AgentRun{}, domain.Incident{}, domain.RoomEvent{}, err
	}
	return run, incident, event, nil
}

// RecordAgentStep 在有效租约下幂等记录 Agent Step，并推进 Run 状态与房间事件。诊断/验证终态会完成 Run，中间步骤只更新 current_step。
func (s *Store) RecordAgentStep(ctx context.Context, runID string, input domain.AgentStepInput) (domain.AgentStep, domain.RoomEvent, bool, error) {
	if input.TaskID == "" || input.FencingToken < 1 || input.StepKey == "" || input.AgentName == "" || input.StepType == "" || input.Summary == "" {
		return domain.AgentStep{}, domain.RoomEvent{}, false, domain.ErrInvalid
	}
	if input.OccurredAt.IsZero() {
		input.OccurredAt = time.Now().UTC()
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.AgentStep{}, domain.RoomEvent{}, false, err
	}
	defer tx.Rollback(ctx)
	var leaseValid bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM agent_tasks WHERE id=$1 AND agent_run_id=$2
		AND status='LEASED' AND fencing_token=$3 AND lease_until>now())`, input.TaskID, runID, input.FencingToken).Scan(&leaseValid); err != nil {
		return domain.AgentStep{}, domain.RoomEvent{}, false, err
	}
	if !leaseValid {
		return domain.AgentStep{}, domain.RoomEvent{}, false, domain.ErrConflict
	}
	var roomID string
	if err = tx.QueryRow(ctx, `SELECT r.id FROM agent_runs ar JOIN rooms r ON r.incident_id=ar.incident_id WHERE ar.id=$1 FOR UPDATE OF ar`, runID).Scan(&roomID); err != nil {
		return domain.AgentStep{}, domain.RoomEvent{}, false, translate(err)
	}
	var step domain.AgentStep
	var created bool
	err = tx.QueryRow(ctx, `WITH inserted AS (
		INSERT INTO agent_steps(agent_run_id,step_key,agent_name,step_type,status,summary,output_json,occurred_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT(agent_run_id,step_key) DO NOTHING
		RETURNING id,agent_run_id,step_key,agent_name,step_type,status,summary,output_json,occurred_at,created_at,true AS created
	)
	SELECT * FROM inserted UNION ALL
	SELECT id,agent_run_id,step_key,agent_name,step_type,status,summary,output_json,occurred_at,created_at,false
	FROM agent_steps WHERE agent_run_id=$1 AND step_key=$2 LIMIT 1`,
		runID, input.StepKey, input.AgentName, input.StepType, input.Status, input.Summary, input.Output, input.OccurredAt).Scan(
		&step.ID, &step.AgentRunID, &step.StepKey, &step.AgentName, &step.StepType, &step.Status, &step.Summary, &step.Output, &step.OccurredAt, &step.CreatedAt, &created)
	if err != nil {
		return domain.AgentStep{}, domain.RoomEvent{}, false, err
	}
	if !created {
		if err = tx.Commit(ctx); err != nil {
			return domain.AgentStep{}, domain.RoomEvent{}, false, err
		}
		return step, domain.RoomEvent{}, false, nil
	}
	terminal := input.StepType == "DIAGNOSIS" || input.StepType == "VERIFICATION"
	if terminal {
		if input.StepType == "VERIFICATION" {
			_, err = tx.Exec(ctx, `UPDATE agent_runs SET status=$2,current_step='completed',finished_at=now(),updated_at=now() WHERE id=$1 AND status='VERIFYING'`, runID, input.Status)
		} else {
			_, err = tx.Exec(ctx, `UPDATE agent_runs SET status=$2,current_step='completed',result_json=$3,finished_at=now(),updated_at=now() WHERE id=$1`, runID, input.Status, input.Output)
		}
	} else {
		_, err = tx.Exec(ctx, `UPDATE agent_runs SET status='RUNNING',current_step=$2,updated_at=now() WHERE id=$1 AND status IN ('PENDING','RUNNING')`, runID, input.StepKey)
	}
	if err != nil {
		return domain.AgentStep{}, domain.RoomEvent{}, false, err
	}
	payload, _ := json.Marshal(map[string]any{"run_id": runID, "step_key": input.StepKey, "agent_name": input.AgentName, "step_type": input.StepType, "status": input.Status, "summary": input.Summary, "output": json.RawMessage(input.Output)})
	eventType := "agent.step.completed"
	if input.StepType == "DIAGNOSIS" {
		eventType = "agent.run.completed"
	} else if input.StepType == "VERIFICATION" {
		eventType = "agent.verification.completed"
	}
	event, err := appendEventTx(ctx, tx, roomID, eventType, "AGENT", nil, nil, payload)
	if err != nil {
		return domain.AgentStep{}, domain.RoomEvent{}, false, err
	}
	if err = tx.Commit(ctx); err != nil {
		return domain.AgentStep{}, domain.RoomEvent{}, false, err
	}
	return step, event, true, nil
}

// FailAgentRun 将 Agent Run 标为 FAILED 并写入房间失败事件。运行时不可用或未走任务失败路径时，用它保证房间时间线可见。
func (s *Store) FailAgentRun(ctx context.Context, runID string, cause error) (domain.RoomEvent, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.RoomEvent{}, err
	}
	defer tx.Rollback(ctx)
	var roomID string
	message := "agent runtime unavailable"
	if cause != nil {
		message = cause.Error()
	}
	err = tx.QueryRow(ctx, `UPDATE agent_runs ar SET status='FAILED',current_step='failed',error_message=$2,finished_at=now(),updated_at=now()
		FROM rooms r WHERE ar.id=$1 AND r.incident_id=ar.incident_id RETURNING r.id`, runID, message).Scan(&roomID)
	if err != nil {
		return domain.RoomEvent{}, translate(err)
	}
	payload, _ := json.Marshal(map[string]any{"run_id": runID, "status": "FAILED", "error": message})
	event, err := appendEventTx(ctx, tx, roomID, "agent.run.failed", "AGENT", nil, nil, payload)
	if err != nil {
		return domain.RoomEvent{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return domain.RoomEvent{}, err
	}
	return event, nil
}

// GetLatestAgentRun 返回房间成员可见的最新 Agent Run。前端用它展示当前调查进度与诊断结果。
func (s *Store) GetLatestAgentRun(ctx context.Context, userID, incidentID string) (domain.AgentRun, error) {
	var run domain.AgentRun
	err := s.pool.QueryRow(ctx, `SELECT ar.id,ar.incident_id,ar.status,ar.current_step,ar.model,ar.prompt_version,ar.deadline_at,
		ar.token_budget,ar.step_budget,COALESCE(ar.result_json,'{}'::jsonb),ar.error_message,ar.started_at,ar.finished_at,ar.created_at,ar.updated_at
		FROM agent_runs ar JOIN rooms r ON r.incident_id=ar.incident_id JOIN room_members rm ON rm.room_id=r.id
		WHERE ar.incident_id=$1 AND rm.user_id=$2 ORDER BY ar.created_at DESC LIMIT 1`, incidentID, userID).Scan(
		&run.ID, &run.IncidentID, &run.Status, &run.CurrentStep, &run.Model, &run.PromptVersion, &run.DeadlineAt, &run.TokenBudget, &run.StepBudget,
		&run.Result, &run.ErrorMessage, &run.StartedAt, &run.FinishedAt, &run.CreatedAt, &run.UpdatedAt)
	return run, translate(err)
}

// ListAgentSteps 列出房间成员可见的某次 Run 的全部 Step。前端用它回放调查过程。
func (s *Store) ListAgentSteps(ctx context.Context, userID, runID string) ([]domain.AgentStep, error) {
	rows, err := s.pool.Query(ctx, `SELECT s.id,s.agent_run_id,s.step_key,s.agent_name,s.step_type,s.status,s.summary,s.output_json,s.occurred_at,s.created_at
		FROM agent_steps s JOIN agent_runs ar ON ar.id=s.agent_run_id JOIN rooms r ON r.incident_id=ar.incident_id
		JOIN room_members rm ON rm.room_id=r.id WHERE s.agent_run_id=$1 AND rm.user_id=$2 ORDER BY s.occurred_at,s.id`, runID, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	steps := make([]domain.AgentStep, 0)
	for rows.Next() {
		var step domain.AgentStep
		if err := rows.Scan(&step.ID, &step.AgentRunID, &step.StepKey, &step.AgentName, &step.StepType, &step.Status, &step.Summary, &step.Output, &step.OccurredAt, &step.CreatedAt); err != nil {
			return nil, err
		}
		steps = append(steps, step)
	}
	return steps, rows.Err()
}
