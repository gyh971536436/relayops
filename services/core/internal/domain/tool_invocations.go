// tool_invocations.go 定义可审计的 Tool Call 输入和结果。
package domain

import (
	"encoding/json"
	"time"
)

type ToolInvocationInput struct {
	TraceID         string          `json:"trace_id,omitempty"`
	RunID           string          `json:"run_id"`
	TaskID          string          `json:"task_id"`
	CheckpointID    *string         `json:"checkpoint_id,omitempty"`
	InvocationKey   string          `json:"invocation_key"`
	SkillID         string          `json:"skill_id"`
	SkillVersion    string          `json:"skill_version"`
	AgentName       string          `json:"agent_name"`
	ToolName        string          `json:"tool_name"`
	ToolVersion     string          `json:"tool_version"`
	Arguments       json.RawMessage `json:"arguments"`
	ArgumentsSHA256 string          `json:"arguments_sha256"`
	RiskLevel       string          `json:"risk_level"`
	PolicyDecision  string          `json:"policy_decision"`
	Status          string          `json:"status"`
	ResultSummary   json.RawMessage `json:"result_summary,omitempty"`
	ErrorCode       *string         `json:"error_code,omitempty"`
	LatencyMS       *int64          `json:"latency_ms,omitempty"`
	StartedAt       *time.Time      `json:"started_at,omitempty"`
	FinishedAt      *time.Time      `json:"finished_at,omitempty"`
}

type ToolInvocation struct {
	ID string `json:"invocation_id"`
	ToolInvocationInput
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}
