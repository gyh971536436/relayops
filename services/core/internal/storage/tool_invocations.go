// tool_invocations.go 持久化 Allow-list 工具调用审计记录。
package storage

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/relayops/relayops/services/core/internal/domain"
)

// RecordToolInvocation 幂等写入 Allow-list 工具调用审计。Agent 每次调工具都落库，便于 Trace 与策略拒绝事后核查。
func (s *Store) RecordToolInvocation(ctx context.Context, input domain.ToolInvocationInput) (domain.ToolInvocation, error) {
	if input.RunID == "" || input.TaskID == "" || input.InvocationKey == "" || input.SkillID == "" ||
		input.SkillVersion == "" || input.AgentName == "" || input.ToolName == "" || input.ToolVersion == "" ||
		input.ArgumentsSHA256 == "" || !json.Valid(input.Arguments) {
		return domain.ToolInvocation{}, domain.ErrInvalid
	}
	input.PolicyDecision = strings.ToUpper(input.PolicyDecision)
	input.Status = strings.ToUpper(input.Status)
	if input.PolicyDecision != "ALLOWED" && input.PolicyDecision != "DENIED" {
		return domain.ToolInvocation{}, domain.ErrInvalid
	}
	if input.RiskLevel != "L0" && input.RiskLevel != "L1" && input.RiskLevel != "L2" && input.RiskLevel != "L3" {
		return domain.ToolInvocation{}, domain.ErrInvalid
	}
	if len(input.ResultSummary) == 0 {
		input.ResultSummary = json.RawMessage(`{}`)
	}
	var value domain.ToolInvocation
	err := s.pool.QueryRow(ctx, `INSERT INTO agent_tool_invocations
		(agent_run_id,task_id,checkpoint_id,invocation_key,skill_id,skill_version,agent_name,tool_name,tool_version,
		 arguments_json,arguments_sha256,risk_level,policy_decision,status,result_summary_json,error_code,latency_ms,started_at,finished_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19)
		ON CONFLICT(invocation_key) DO UPDATE SET
		 policy_decision=EXCLUDED.policy_decision,status=EXCLUDED.status,result_summary_json=EXCLUDED.result_summary_json,
		 error_code=EXCLUDED.error_code,latency_ms=EXCLUDED.latency_ms,started_at=COALESCE(agent_tool_invocations.started_at,EXCLUDED.started_at),
		 finished_at=EXCLUDED.finished_at,updated_at=now()
		WHERE agent_tool_invocations.agent_run_id=EXCLUDED.agent_run_id AND agent_tool_invocations.task_id=EXCLUDED.task_id
		 AND agent_tool_invocations.arguments_sha256=EXCLUDED.arguments_sha256
		RETURNING id,created_at,updated_at`, input.RunID, input.TaskID, input.CheckpointID, input.InvocationKey,
		input.SkillID, input.SkillVersion, input.AgentName, input.ToolName, input.ToolVersion, input.Arguments,
		input.ArgumentsSHA256, input.RiskLevel, input.PolicyDecision, input.Status, input.ResultSummary,
		input.ErrorCode, input.LatencyMS, input.StartedAt, input.FinishedAt).Scan(&value.ID, &value.CreatedAt, &value.UpdatedAt)
	if err == pgx.ErrNoRows {
		return domain.ToolInvocation{}, domain.ErrConflict
	}
	if err != nil {
		return domain.ToolInvocation{}, translate(err)
	}
	value.ToolInvocationInput = input
	return value, nil
}
