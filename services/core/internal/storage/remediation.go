package storage

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/relayops/relayops/services/core/internal/domain"
)

const rollbackTool = "rollback_demo_deployment"

func scanRemediation(row pgx.Row) (domain.Remediation, error) {
	var value domain.Remediation
	err := row.Scan(
		&value.ToolCall.ID, &value.ToolCall.AgentRunID, &value.ToolCall.IncidentID, &value.ToolCall.ToolName,
		&value.ToolCall.Arguments, &value.ToolCall.RiskLevel, &value.ToolCall.IdempotencyKey, &value.ToolCall.Status,
		&value.ToolCall.Result, &value.ToolCall.ErrorCode, &value.ToolCall.StartedAt, &value.ToolCall.FinishedAt,
		&value.ToolCall.CreatedAt, &value.ToolCall.UpdatedAt,
		&value.Approval.ID, &value.Approval.ToolCallID, &value.Approval.Status, &value.Approval.RequestedBy,
		&value.Approval.DecidedBy, &value.Approval.Reason, &value.Approval.ExpiresAt, &value.Approval.DecidedAt,
		&value.Approval.Version, &value.Approval.CreatedAt, &value.Approval.UpdatedAt,
	)
	return value, err
}

const remediationColumns = `SELECT tc.id,tc.agent_run_id,tc.incident_id,tc.tool_name,tc.arguments_json,tc.risk_level,
	tc.idempotency_key,tc.status,COALESCE(tc.result_json,'{}'::jsonb),tc.error_code,tc.started_at,tc.finished_at,
	tc.created_at,tc.updated_at,a.id,a.tool_call_id,a.status,a.requested_by,a.decided_by,a.reason,a.expires_at,
	a.decided_at,a.version,a.created_at,a.updated_at FROM tool_calls tc JOIN approvals a ON a.tool_call_id=tc.id`

func (s *Store) CreateRemediationProposal(ctx context.Context, runID string) (domain.Remediation, []domain.RoomEvent, bool, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.Remediation{}, nil, false, err
	}
	defer tx.Rollback(ctx)
	var incidentID, roomID, service, environment string
	err = tx.QueryRow(ctx, `SELECT ar.incident_id,r.id,i.service_name,i.environment FROM agent_runs ar
		JOIN incidents i ON i.id=ar.incident_id JOIN rooms r ON r.incident_id=i.id WHERE ar.id=$1 FOR UPDATE OF ar`, runID).
		Scan(&incidentID, &roomID, &service, &environment)
	if err != nil {
		return domain.Remediation{}, nil, false, translate(err)
	}
	key := "incident:" + incidentID + ":rollback:" + service + ":" + environment + ":v41"
	args, _ := json.Marshal(map[string]any{"service": service, "environment": environment, "expected_current_version": "v42", "target_version": "v41"})
	var toolCallID string
	err = tx.QueryRow(ctx, `INSERT INTO tool_calls(agent_run_id,incident_id,tool_name,arguments_json,risk_level,idempotency_key,status)
		VALUES($1,$2,$3,$4,'L3',$5,'WAITING_APPROVAL') ON CONFLICT(idempotency_key) DO NOTHING RETURNING id`, runID, incidentID, rollbackTool, args, key).Scan(&toolCallID)
	created := err == nil
	if err != nil && err != pgx.ErrNoRows {
		return domain.Remediation{}, nil, false, translate(err)
	}
	if created {
		_, err = tx.Exec(ctx, `INSERT INTO approvals(tool_call_id,status,expires_at) VALUES($1,'PENDING',now()+interval '15 minutes')`, toolCallID)
		if err == nil {
			_, err = tx.Exec(ctx, `UPDATE agent_runs SET status='WAITING_APPROVAL',current_step='approval',finished_at=NULL,updated_at=now() WHERE id=$1`, runID)
		}
		if err != nil {
			return domain.Remediation{}, nil, false, err
		}
	}
	value, err := scanRemediation(tx.QueryRow(ctx, remediationColumns+` WHERE tc.idempotency_key=$1`, key))
	if err != nil {
		return domain.Remediation{}, nil, false, translate(err)
	}
	var events []domain.RoomEvent
	if created {
		for _, spec := range []struct {
			kind    string
			payload map[string]any
		}{
			{"tool.call.proposed", map[string]any{"tool_call_id": value.ToolCall.ID, "tool_name": value.ToolCall.ToolName, "risk_level": "L3", "arguments": json.RawMessage(args)}},
			{"approval.requested", map[string]any{"approval_id": value.Approval.ID, "tool_call_id": value.ToolCall.ID, "expires_at": value.Approval.ExpiresAt}},
		} {
			payload, _ := json.Marshal(spec.payload)
			event, appendErr := appendEventTx(ctx, tx, roomID, spec.kind, "AGENT", nil, nil, payload)
			if appendErr != nil {
				return domain.Remediation{}, nil, false, appendErr
			}
			events = append(events, event)
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return domain.Remediation{}, nil, false, err
	}
	return value, events, created, nil
}

func (s *Store) GetLatestRemediation(ctx context.Context, userID, incidentID string) (domain.Remediation, error) {
	value, err := scanRemediation(s.pool.QueryRow(ctx, remediationColumns+` JOIN rooms r ON r.incident_id=tc.incident_id
		JOIN room_members rm ON rm.room_id=r.id WHERE tc.incident_id=$1 AND rm.user_id=$2 ORDER BY tc.created_at DESC LIMIT 1`, incidentID, userID))
	return value, translate(err)
}

func (s *Store) DecideApproval(ctx context.Context, userID, approvalID string, input domain.ApprovalDecisionInput) (domain.Remediation, domain.RoomEvent, error) {
	decision := strings.ToUpper(input.Decision)
	if decision != "APPROVED" && decision != "REJECTED" {
		return domain.Remediation{}, domain.RoomEvent{}, domain.ErrInvalid
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.Remediation{}, domain.RoomEvent{}, err
	}
	defer tx.Rollback(ctx)
	var roomID string
	err = tx.QueryRow(ctx, `SELECT r.id FROM approvals a JOIN tool_calls tc ON tc.id=a.tool_call_id JOIN rooms r ON r.incident_id=tc.incident_id
		JOIN room_members rm ON rm.room_id=r.id WHERE a.id=$1 AND rm.user_id=$2 FOR UPDATE OF a`, approvalID, userID).Scan(&roomID)
	if err != nil {
		return domain.Remediation{}, domain.RoomEvent{}, translate(err)
	}
	tag, err := tx.Exec(ctx, `UPDATE approvals SET status=$2,decided_by=$3,reason=$4,decided_at=now(),version=version+1,updated_at=now()
		WHERE id=$1 AND status='PENDING' AND expires_at>now() AND version=$5`, approvalID, decision, userID, input.Reason, input.ExpectedVersion)
	if err != nil {
		return domain.Remediation{}, domain.RoomEvent{}, err
	}
	if tag.RowsAffected() != 1 {
		return domain.Remediation{}, domain.RoomEvent{}, domain.ErrConflict
	}
	toolStatus := decision
	_, err = tx.Exec(ctx, `UPDATE tool_calls tc SET status=$2,updated_at=now() FROM approvals a WHERE a.id=$1 AND tc.id=a.tool_call_id`, approvalID, toolStatus)
	if err == nil && decision == "REJECTED" {
		_, err = tx.Exec(ctx, `UPDATE agent_runs ar SET status='PARTIAL',current_step='rejected',finished_at=now(),updated_at=now() FROM tool_calls tc JOIN approvals a ON a.tool_call_id=tc.id WHERE a.id=$1 AND ar.id=tc.agent_run_id`, approvalID)
	}
	if err != nil {
		return domain.Remediation{}, domain.RoomEvent{}, err
	}
	value, err := scanRemediation(tx.QueryRow(ctx, remediationColumns+` WHERE a.id=$1`, approvalID))
	if err != nil {
		return domain.Remediation{}, domain.RoomEvent{}, translate(err)
	}
	payload, _ := json.Marshal(map[string]any{"approval_id": approvalID, "tool_call_id": value.ToolCall.ID, "decision": decision, "reason": input.Reason})
	event, err := appendEventTx(ctx, tx, roomID, "approval.decided", "USER", &userID, nil, payload)
	if err != nil {
		return domain.Remediation{}, domain.RoomEvent{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return domain.Remediation{}, domain.RoomEvent{}, err
	}
	return value, event, nil
}

func (s *Store) MarkToolRunning(ctx context.Context, toolCallID string) error {
	tag, err := s.pool.Exec(ctx, `UPDATE tool_calls SET status='RUNNING',started_at=now(),updated_at=now() WHERE id=$1 AND status='APPROVED'`, toolCallID)
	if err == nil && tag.RowsAffected() != 1 {
		return domain.ErrConflict
	}
	if err == nil {
		_, err = s.pool.Exec(ctx, `UPDATE agent_runs ar SET status='EXECUTING',current_step='execute',updated_at=now() FROM tool_calls tc WHERE tc.id=$1 AND ar.id=tc.agent_run_id`, toolCallID)
	}
	return err
}

func (s *Store) CompleteTool(ctx context.Context, toolCallID string, result domain.ExecuteToolResult, executionErr error) (domain.RoomEvent, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.RoomEvent{}, err
	}
	defer tx.Rollback(ctx)
	status, code := "SUCCEEDED", ""
	if executionErr != nil {
		status, code = "FAILED_RETRYABLE", executionErr.Error()
	}
	resultJSON, _ := json.Marshal(result)
	var roomID, runID string
	err = tx.QueryRow(ctx, `UPDATE tool_calls tc SET status=$2,result_json=$3,error_code=NULLIF($4,''),finished_at=now(),updated_at=now()
		FROM rooms r WHERE tc.id=$1 AND r.incident_id=tc.incident_id RETURNING r.id,tc.agent_run_id`, toolCallID, status, resultJSON, code).Scan(&roomID, &runID)
	if err != nil {
		return domain.RoomEvent{}, translate(err)
	}
	if executionErr == nil {
		_, err = tx.Exec(ctx, `UPDATE agent_runs SET status='VERIFYING',current_step='verify',updated_at=now() WHERE id=$1`, runID)
	} else {
		_, err = tx.Exec(ctx, `UPDATE agent_runs SET status='PARTIAL',current_step='execution_failed',error_message=$2,finished_at=now(),updated_at=now() WHERE id=$1`, runID, code)
	}
	if err != nil {
		return domain.RoomEvent{}, err
	}
	payload, _ := json.Marshal(map[string]any{"tool_call_id": toolCallID, "status": status, "result": result})
	event, err := appendEventTx(ctx, tx, roomID, "tool.call.completed", "SYSTEM", nil, nil, payload)
	if err != nil {
		return domain.RoomEvent{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return domain.RoomEvent{}, err
	}
	return event, nil
}

func (s *Store) GetAgentRunAndIncident(ctx context.Context, runID string) (domain.AgentRun, domain.Incident, error) {
	var run domain.AgentRun
	var incident domain.Incident
	err := s.pool.QueryRow(ctx, `SELECT ar.id,ar.incident_id,ar.status,ar.current_step,ar.model,ar.prompt_version,ar.deadline_at,
		ar.token_budget,ar.step_budget,COALESCE(ar.result_json,'{}'),ar.error_message,ar.started_at,ar.finished_at,ar.created_at,ar.updated_at,
		i.id,r.id,i.title,i.severity,i.status,i.service_name,i.environment,i.alert_fingerprint,i.commander_id,i.version,r.last_seq,
		i.started_at,i.resolved_at,i.created_at,i.updated_at FROM agent_runs ar JOIN incidents i ON i.id=ar.incident_id JOIN rooms r ON r.incident_id=i.id WHERE ar.id=$1`, runID).Scan(
		&run.ID, &run.IncidentID, &run.Status, &run.CurrentStep, &run.Model, &run.PromptVersion, &run.DeadlineAt, &run.TokenBudget, &run.StepBudget, &run.Result, &run.ErrorMessage, &run.StartedAt, &run.FinishedAt, &run.CreatedAt, &run.UpdatedAt,
		&incident.ID, &incident.RoomID, &incident.Title, &incident.Severity, &incident.Status, &incident.ServiceName, &incident.Environment, &incident.AlertFingerprint, &incident.CommanderID, &incident.Version, &incident.LastSeq, &incident.StartedAt, &incident.ResolvedAt, &incident.CreatedAt, &incident.UpdatedAt)
	return run, incident, translate(err)
}
