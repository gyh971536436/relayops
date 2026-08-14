// trace.go 追加 Trace Event 以及模型/工具耗时记录，支持审计。
package storage

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/relayops/relayops/services/core/internal/domain"
)

// runTraceID 把 Run UUID 去连字符作为默认 Trace ID。尚无房间级 trace 时，Run 与执行路径用它串联审计事件。
func runTraceID(runID string) string { return strings.ReplaceAll(runID, "-", "") }

// sanitizeTraceAttributes 脱敏 attributes 中的 token/secret/prompt 等字段。写入 Trace 前调用，避免审计日志泄漏敏感内容。
func sanitizeTraceAttributes(raw json.RawMessage) (json.RawMessage, error) {
	if len(raw) == 0 {
		return json.RawMessage(`{}`), nil
	}
	var value any
	if json.Unmarshal(raw, &value) != nil {
		return nil, domain.ErrInvalid
	}
	var clean func(any) any
	clean = func(item any) any {
		switch typed := item.(type) {
		case map[string]any:
			result := map[string]any{}
			for key, child := range typed {
				lower := strings.ToLower(key)
				if strings.Contains(lower, "token") || strings.Contains(lower, "secret") || strings.Contains(lower, "password") || strings.Contains(lower, "authorization") || strings.Contains(lower, "prompt") || strings.Contains(lower, "content") {
					result[key] = "[REDACTED]"
				} else {
					result[key] = clean(child)
				}
			}
			return result
		case []any:
			result := make([]any, len(typed))
			for index, child := range typed {
				result[index] = clean(child)
			}
			return result
		default:
			return item
		}
	}
	return json.Marshal(clean(value))
}

// recordTraceTx 在事务内按 event_key 幂等追加 Trace Event。Agent Run、审批与执行状态变更都通过它进入可审计时间线。
func recordTraceTx(ctx context.Context, tx pgx.Tx, input domain.TraceEventInput) (domain.TraceEvent, bool, error) {
	if input.RunID == "" || input.EventKey == "" || input.EventType == "" || input.Status == "" {
		return domain.TraceEvent{}, false, domain.ErrInvalid
	}
	if input.TraceID == "" {
		input.TraceID = runTraceID(input.RunID)
	}
	if input.OccurredAt.IsZero() {
		input.OccurredAt = time.Now().UTC()
	}
	attributes, err := sanitizeTraceAttributes(input.Attributes)
	if err != nil {
		return domain.TraceEvent{}, false, err
	}
	input.Attributes = attributes
	if input.ParentEventID == nil {
		var parent string
		if parentErr := tx.QueryRow(ctx, `SELECT id FROM agent_trace_events WHERE agent_run_id=$1 ORDER BY occurred_at DESC,id DESC LIMIT 1`, input.RunID).Scan(&parent); parentErr == nil {
			input.ParentEventID = &parent
		}
	}
	var event domain.TraceEvent
	var created bool
	err = tx.QueryRow(ctx, `WITH inserted AS (
		INSERT INTO agent_trace_events(trace_id,agent_run_id,task_id,parent_event_id,event_key,event_type,stage,agent_name,skill_id,skill_version,tool_invocation_id,checkpoint_id,status,attributes_json,content_sha256,occurred_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16) ON CONFLICT(agent_run_id,event_key) DO NOTHING
		RETURNING id,created_at,true)
		SELECT * FROM inserted UNION ALL SELECT id,created_at,false FROM agent_trace_events WHERE agent_run_id=$2 AND event_key=$5 LIMIT 1`,
		input.TraceID, input.RunID, input.TaskID, input.ParentEventID, input.EventKey, input.EventType, input.Stage, input.AgentName, input.SkillID, input.SkillVersion, input.ToolInvocationID, input.CheckpointID, input.Status, input.Attributes, input.ContentSHA256, input.OccurredAt).Scan(&event.ID, &event.CreatedAt, &created)
	event.TraceEventInput = input
	return event, created, translate(err)
}

// RecordTraceEvent 独立事务写入一条 Trace Event。Agent Worker 在非业务事务路径上报阶段事件时使用。
func (s *Store) RecordTraceEvent(ctx context.Context, input domain.TraceEventInput) (domain.TraceEvent, bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return domain.TraceEvent{}, false, err
	}
	defer tx.Rollback(ctx)
	event, created, err := recordTraceTx(ctx, tx, input)
	if err != nil {
		return domain.TraceEvent{}, false, err
	}
	if err = tx.Commit(ctx); err != nil {
		return domain.TraceEvent{}, false, err
	}
	return event, created, nil
}

// ListTrace 列出房间成员可见的某次 Run 的 Trace Event。前端用它回放调查、工具与执行审计。
func (s *Store) ListTrace(ctx context.Context, userID, runID string) ([]domain.TraceEvent, error) {
	rows, err := s.pool.Query(ctx, `SELECT e.id,e.trace_id,e.agent_run_id,e.task_id,e.parent_event_id,e.event_key,e.event_type,e.stage,e.agent_name,e.skill_id,e.skill_version,e.tool_invocation_id,e.checkpoint_id,e.status,e.attributes_json,e.content_sha256,e.occurred_at,e.created_at
		FROM agent_trace_events e JOIN agent_runs ar ON ar.id=e.agent_run_id JOIN rooms r ON r.incident_id=ar.incident_id JOIN room_members rm ON rm.room_id=r.id
		WHERE e.agent_run_id=$1 AND rm.user_id=$2 ORDER BY e.occurred_at,e.id`, runID, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []domain.TraceEvent{}
	for rows.Next() {
		var e domain.TraceEvent
		if err = rows.Scan(&e.ID, &e.TraceID, &e.RunID, &e.TaskID, &e.ParentEventID, &e.EventKey, &e.EventType, &e.Stage, &e.AgentName, &e.SkillID, &e.SkillVersion, &e.ToolInvocationID, &e.CheckpointID, &e.Status, &e.Attributes, &e.ContentSHA256, &e.OccurredAt, &e.CreatedAt); err != nil {
			return nil, err
		}
		result = append(result, e)
	}
	return result, rows.Err()
}

// AgentMetricsSummary 汇总某次 Run 的事件数、工具调用、Checkpoint 与 token 消耗。房间成员用它查看调查成本与拒绝次数。
func (s *Store) AgentMetricsSummary(ctx context.Context, userID, runID string) (domain.MetricsSummary, error) {
	var value domain.MetricsSummary
	err := s.pool.QueryRow(ctx, `SELECT COALESCE((SELECT trace_id FROM agent_trace_events WHERE agent_run_id=ar.id ORDER BY occurred_at LIMIT 1),replace(ar.id::text,'-','')),
		(SELECT count(*) FROM agent_trace_events WHERE agent_run_id=ar.id),
		(SELECT count(*) FROM agent_tool_invocations WHERE agent_run_id=ar.id),
		(SELECT count(*) FROM agent_tool_invocations WHERE agent_run_id=ar.id AND policy_decision='DENIED'),
		(SELECT count(*) FROM agent_checkpoints WHERE agent_run_id=ar.id),
		(SELECT COALESCE(sum(input_tokens),0) FROM agent_model_calls WHERE agent_run_id=ar.id),
		(SELECT COALESCE(sum(output_tokens),0) FROM agent_model_calls WHERE agent_run_id=ar.id),
		GREATEST(0,extract(epoch from (COALESCE(ar.finished_at,now())-ar.started_at))*1000)::bigint
		FROM agent_runs ar JOIN rooms r ON r.incident_id=ar.incident_id JOIN room_members rm ON rm.room_id=r.id
		WHERE ar.id=$1 AND rm.user_id=$2`, runID, userID).Scan(&value.TraceID, &value.EventCount, &value.ToolCalls, &value.ToolDenied, &value.Checkpoints, &value.InputTokens, &value.OutputTokens, &value.DurationMS)
	return value, translate(err)
}

// RecordModelCall 幂等记录模型调用的 token 与延迟。Agent 每次 LLM 请求落库，供 MetricsSummary 与成本审计。
func (s *Store) RecordModelCall(ctx context.Context, input domain.ModelCallInput) error {
	if input.RunID == "" || input.CallKey == "" || input.Model == "" || input.PromptVersion == "" || len(input.RequestSHA256) != 64 || input.InputTokens < 0 || input.OutputTokens < 0 {
		return domain.ErrInvalid
	}
	if input.TraceID == "" {
		input.TraceID = runTraceID(input.RunID)
	}
	if input.StartedAt.IsZero() {
		input.StartedAt = time.Now().UTC()
	}
	_, err := s.pool.Exec(ctx, `INSERT INTO agent_model_calls(trace_id,agent_run_id,call_key,stage,agent_name,model,prompt_version,request_sha256,response_sha256,input_tokens,output_tokens,latency_ms,status,error_code,started_at,finished_at)VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)ON CONFLICT(agent_run_id,call_key)DO NOTHING`, input.TraceID, input.RunID, input.CallKey, input.Stage, input.AgentName, input.Model, input.PromptVersion, input.RequestSHA256, input.ResponseSHA256, input.InputTokens, input.OutputTokens, input.LatencyMS, input.Status, input.ErrorCode, input.StartedAt, input.FinishedAt)
	return err
}
