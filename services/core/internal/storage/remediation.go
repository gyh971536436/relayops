// remediation.go 持久化 ToolCall、审批、版本检查和执行请求。
package storage

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/relayops/relayops/services/core/internal/domain"
)

const rollbackTool = "rollback_demo_deployment"

// scanRemediation 将 ToolCall+Approval 联表行映射为 Remediation。提案、查询与审批回读共用它。
func scanRemediation(row pgx.Row) (domain.Remediation, error) {
	var value domain.Remediation
	var proposalJSON []byte
	err := row.Scan(
		&value.ToolCall.ID, &value.ToolCall.AgentRunID, &value.ToolCall.IncidentID, &value.ToolCall.ToolName,
		&value.ToolCall.Arguments, &value.ToolCall.RiskLevel, &value.ToolCall.IdempotencyKey, &value.ToolCall.Status,
		&value.ToolCall.Result, &value.ToolCall.ErrorCode, &value.ToolCall.StartedAt, &value.ToolCall.FinishedAt,
		&value.ToolCall.CreatedAt, &value.ToolCall.UpdatedAt,
		&proposalJSON,
		&value.Approval.ID, &value.Approval.ToolCallID, &value.Approval.Status, &value.Approval.RequestedBy,
		&value.Approval.DecidedBy, &value.Approval.Reason, &value.Approval.ExpiresAt, &value.Approval.DecidedAt,
		&value.Approval.Version, &value.Approval.CreatedAt, &value.Approval.UpdatedAt,
	)
	if err == nil && len(proposalJSON) > 0 && string(proposalJSON) != "{}" {
		err = json.Unmarshal(proposalJSON, &value.Proposal)
	}
	return value, err
}

const remediationColumns = `SELECT tc.id,tc.agent_run_id,tc.incident_id,tc.tool_name,tc.arguments_json,tc.risk_level,
	tc.idempotency_key,tc.status,COALESCE(tc.result_json,'{}'::jsonb),tc.error_code,tc.started_at,tc.finished_at,
	tc.created_at,tc.updated_at,COALESCE(tc.proposal_json,'{}'::jsonb),a.id,a.tool_call_id,a.status,a.requested_by,a.decided_by,a.reason,a.expires_at,
	 a.decided_at,a.version,a.created_at,a.updated_at FROM tool_calls tc JOIN approvals a ON a.tool_call_id=tc.id`

// CreateRemediationProposal 按幂等键提出 L3 回滚 ToolCall 并创建待审批单。诊断完成后 Agent 用它把修复动作送进房间等待人工批准。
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
	args, _ := json.Marshal(map[string]any{"service": service, "environment": environment, "expected_current_version": "v42", "target_version": "v41"})
	proposal := domain.ActionProposal{
		ProposalID: "incident:" + incidentID + ":rollback:" + service + ":" + environment,
		Version:    1, ActionType: "rollback", Target: service, Environment: environment,
		Parameters: args, EvidenceIDs: []string{}, ExpectedOutcome: "error rate and latency return to the pre-incident SLO window",
		RiskLevel: "HIGH", Preconditions: []string{"incident is still open", "target version is available", "required evidence is complete"},
		RollbackPlan: "stop execution and reconcile target state if the result is unknown", ExpiresAt: time.Now().UTC().Add(15 * time.Minute),
	}
	proposal.ProposalHash = domain.CalculateActionProposalHash(proposal)
	proposalJSON, _ := json.Marshal(proposal)
	key := domain.ActionExecutionIdempotencyKey(proposal)
	var toolCallID string
	err = tx.QueryRow(ctx, `INSERT INTO tool_calls(agent_run_id,incident_id,tool_name,arguments_json,risk_level,idempotency_key,status,proposal_json)
		VALUES($1,$2,$3,$4,'L3',$5,'WAITING_APPROVAL',$6) ON CONFLICT(idempotency_key) DO NOTHING RETURNING id`, runID, incidentID, rollbackTool, args, key, proposalJSON).Scan(&toolCallID)
	created := err == nil
	if err != nil && err != pgx.ErrNoRows {
		return domain.Remediation{}, nil, false, translate(err)
	}
	if created {
		_, err = tx.Exec(ctx, `INSERT INTO approvals(tool_call_id,status,expires_at,proposal_hash) VALUES($1,'PENDING',now()+interval '15 minutes',$2)`, toolCallID, proposal.ProposalHash)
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
			{"tool.call.proposed", map[string]any{"tool_call_id": value.ToolCall.ID, "tool_name": value.ToolCall.ToolName, "risk_level": "L3", "arguments": json.RawMessage(args), "proposal_id": value.Proposal.ProposalID, "proposal_version": value.Proposal.Version, "proposal_hash": value.Proposal.ProposalHash}},
			{"approval.requested", map[string]any{"approval_id": value.Approval.ID, "tool_call_id": value.ToolCall.ID, "expires_at": value.Approval.ExpiresAt, "proposal_hash": value.Proposal.ProposalHash}},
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

// GetLatestRemediation 返回房间成员可见的最新修复提案。前端用它展示审批状态与工具参数。
func (s *Store) GetLatestRemediation(ctx context.Context, userID, incidentID string) (domain.Remediation, error) {
	value, err := scanRemediation(s.pool.QueryRow(ctx, remediationColumns+` JOIN rooms r ON r.incident_id=tc.incident_id
		JOIN room_members rm ON rm.room_id=r.id WHERE tc.incident_id=$1 AND rm.user_id=$2 ORDER BY tc.created_at DESC LIMIT 1`, incidentID, userID))
	return value, translate(err)
}

// DecideApproval 在版本检查与角色授权下批准或拒绝修复提案。批准后排队 ExecutionTask，拒绝则把 Agent Run 标 PARTIAL。
func (s *Store) DecideApproval(ctx context.Context, userID, approvalID string, input domain.ApprovalDecisionInput) (domain.Remediation, []domain.RoomEvent, error) {
	decision := strings.ToUpper(input.Decision)
	if decision != "APPROVED" && decision != "REJECTED" {
		return domain.Remediation{}, nil, domain.ErrInvalid
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.Remediation{}, nil, err
	}
	defer tx.Rollback(ctx)
	var roomID, userRole, participantRole, riskLevel, incidentStatus string
	var proposalJSON []byte
	var storedProposalHash *string
	err = tx.QueryRow(ctx, `SELECT r.id,u.system_role,p.role,tc.risk_level,i.status,COALESCE(tc.proposal_json,'{}'::jsonb),a.proposal_hash FROM approvals a
		JOIN tool_calls tc ON tc.id=a.tool_call_id JOIN incidents i ON i.id=tc.incident_id JOIN rooms r ON r.incident_id=tc.incident_id
		JOIN incident_participants p ON p.incident_id=i.id AND p.user_id=$2 JOIN users u ON u.id=p.user_id
		WHERE a.id=$1 FOR UPDATE OF a`, approvalID, userID).Scan(&roomID, &userRole, &participantRole, &riskLevel, &incidentStatus, &proposalJSON, &storedProposalHash)
	if err != nil {
		return domain.Remediation{}, nil, translate(err)
	}
	if participantRole != "COMMANDER" && participantRole != "RESPONDER" {
		return domain.Remediation{}, nil, domain.ErrForbidden
	}
	if decision == "APPROVED" && riskLevel == "L3" && userRole != "APPROVER" && userRole != "ADMIN" {
		return domain.Remediation{}, nil, domain.ErrForbidden
	}
	if decision == "APPROVED" && (incidentStatus == "CLOSED" || incidentStatus == "RESOLVED") {
		return domain.Remediation{}, nil, domain.ErrConflict
	}
	if len(proposalJSON) > 0 && string(proposalJSON) != "{}" {
		var proposal domain.ActionProposal
		if err := json.Unmarshal(proposalJSON, &proposal); err != nil || proposal.ProposalHash == "" || proposal.ProposalHash != domain.CalculateActionProposalHash(proposal) {
			return domain.Remediation{}, nil, domain.ErrConflict
		}
		if storedProposalHash != nil && *storedProposalHash != proposal.ProposalHash {
			return domain.Remediation{}, nil, domain.ErrConflict
		}
		if input.ProposalHash != nil && *input.ProposalHash != proposal.ProposalHash {
			return domain.Remediation{}, nil, domain.ErrConflict
		}
		if decision == "APPROVED" && !proposal.ExpiresAt.After(time.Now().UTC()) {
			return domain.Remediation{}, nil, domain.ErrConflict
		}
		if proposal.ActionType != "rollback" || proposal.RiskLevel != "HIGH" || riskLevel != "L3" {
			return domain.Remediation{}, nil, domain.ErrForbidden
		}
	}
	tag, err := tx.Exec(ctx, `UPDATE approvals SET status=$2,decided_by=$3,reason=$4,decided_at=now(),version=version+1,updated_at=now()
		WHERE id=$1 AND status='PENDING' AND expires_at>now() AND version=$5`, approvalID, decision, userID, input.Reason, input.ExpectedVersion)
	if err != nil {
		return domain.Remediation{}, nil, err
	}
	if tag.RowsAffected() != 1 {
		return domain.Remediation{}, nil, domain.ErrConflict
	}
	toolStatus := decision
	if decision == "APPROVED" {
		toolStatus = "QUEUED"
	}
	_, err = tx.Exec(ctx, `UPDATE tool_calls tc SET status=$2,updated_at=now() FROM approvals a WHERE a.id=$1 AND tc.id=a.tool_call_id`, approvalID, toolStatus)
	if err == nil && decision == "REJECTED" {
		_, err = tx.Exec(ctx, `UPDATE agent_runs ar SET status='PARTIAL',current_step='rejected',finished_at=now(),updated_at=now() FROM tool_calls tc JOIN approvals a ON a.tool_call_id=tc.id WHERE a.id=$1 AND ar.id=tc.agent_run_id`, approvalID)
	}
	if err != nil {
		return domain.Remediation{}, nil, err
	}
	if decision == "APPROVED" {
		if _, err = tx.Exec(ctx, `INSERT INTO execution_tasks(tool_call_id) SELECT tool_call_id FROM approvals WHERE id=$1 ON CONFLICT(tool_call_id) DO NOTHING`, approvalID); err != nil {
			return domain.Remediation{}, nil, err
		}
		if _, err = tx.Exec(ctx, `UPDATE agent_runs ar SET status='EXECUTING',current_step='execution_queued',updated_at=now() FROM tool_calls tc JOIN approvals a ON a.tool_call_id=tc.id WHERE a.id=$1 AND ar.id=tc.agent_run_id`, approvalID); err != nil {
			return domain.Remediation{}, nil, err
		}
	}
	value, err := scanRemediation(tx.QueryRow(ctx, remediationColumns+` WHERE a.id=$1`, approvalID))
	if err != nil {
		return domain.Remediation{}, nil, translate(err)
	}
	traceID := runTraceID(value.ToolCall.AgentRunID)
	_ = tx.QueryRow(ctx, `SELECT trace_id FROM agent_trace_events WHERE agent_run_id=$1 ORDER BY occurred_at LIMIT 1`, value.ToolCall.AgentRunID).Scan(&traceID)
	traceAttributes, _ := json.Marshal(map[string]any{"approval_id": approvalID, "decision": decision, "risk_level": riskLevel})
	_, _, err = recordTraceTx(ctx, tx, domain.TraceEventInput{TraceID: traceID, RunID: value.ToolCall.AgentRunID, EventKey: "approval." + approvalID, EventType: "APPROVAL", Status: decision, Attributes: traceAttributes})
	if err != nil {
		return domain.Remediation{}, nil, err
	}
	payload, _ := json.Marshal(map[string]any{"approval_id": approvalID, "tool_call_id": value.ToolCall.ID, "decision": decision, "reason": input.Reason})
	event, err := appendEventTx(ctx, tx, roomID, "approval.decided", "USER", &userID, nil, payload)
	if err != nil {
		return domain.Remediation{}, nil, err
	}
	events := []domain.RoomEvent{event}
	if decision == "APPROVED" {
		queued, _ := json.Marshal(map[string]any{"tool_call_id": value.ToolCall.ID, "status": "QUEUED"})
		queuedEvent, appendErr := appendEventTx(ctx, tx, roomID, "execution.requested", "SYSTEM", nil, nil, queued)
		if appendErr != nil {
			return domain.Remediation{}, nil, appendErr
		}
		events = append(events, queuedEvent)
	}
	if err = tx.Commit(ctx); err != nil {
		return domain.Remediation{}, nil, err
	}
	return value, events, nil
}
