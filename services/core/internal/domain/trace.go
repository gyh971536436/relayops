// trace.go 定义跨服务 Trace、模型调用和工具事件契约。
package domain

import (
	"encoding/json"
	"time"
)

type TraceEventInput struct {
	TraceID          string          `json:"trace_id"`
	RunID            string          `json:"run_id"`
	TaskID           *string         `json:"task_id,omitempty"`
	ParentEventID    *string         `json:"parent_event_id,omitempty"`
	EventKey         string          `json:"event_key"`
	EventType        string          `json:"event_type"`
	Stage            *string         `json:"stage,omitempty"`
	AgentName        *string         `json:"agent_name,omitempty"`
	SkillID          *string         `json:"skill_id,omitempty"`
	SkillVersion     *string         `json:"skill_version,omitempty"`
	ToolInvocationID *string         `json:"tool_invocation_id,omitempty"`
	CheckpointID     *string         `json:"checkpoint_id,omitempty"`
	Status           string          `json:"status"`
	Attributes       json.RawMessage `json:"attributes"`
	ContentSHA256    *string         `json:"content_sha256,omitempty"`
	OccurredAt       time.Time       `json:"occurred_at"`
}

type TraceEvent struct {
	ID string `json:"id"`
	TraceEventInput
	CreatedAt time.Time `json:"created_at"`
}
type MetricsSummary struct {
	TraceID      string `json:"trace_id"`
	EventCount   int    `json:"event_count"`
	ToolCalls    int    `json:"tool_calls"`
	ToolDenied   int    `json:"tool_denied"`
	Checkpoints  int    `json:"checkpoints"`
	InputTokens  int    `json:"input_tokens"`
	OutputTokens int    `json:"output_tokens"`
	DurationMS   int64  `json:"duration_ms"`
}
type ModelCallInput struct {
	TraceID        string     `json:"trace_id"`
	RunID          string     `json:"run_id"`
	CallKey        string     `json:"call_key"`
	Stage          string     `json:"stage"`
	AgentName      string     `json:"agent_name"`
	Model          string     `json:"model"`
	PromptVersion  string     `json:"prompt_version"`
	RequestSHA256  string     `json:"request_sha256"`
	ResponseSHA256 *string    `json:"response_sha256,omitempty"`
	InputTokens    int        `json:"input_tokens"`
	OutputTokens   int        `json:"output_tokens"`
	LatencyMS      *int64     `json:"latency_ms,omitempty"`
	Status         string     `json:"status"`
	ErrorCode      *string    `json:"error_code,omitempty"`
	StartedAt      time.Time  `json:"started_at"`
	FinishedAt     *time.Time `json:"finished_at,omitempty"`
}
