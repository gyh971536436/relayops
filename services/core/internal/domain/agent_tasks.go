// agent_tasks.go 定义持久化 Agent Task 的请求、Lease 和回调模型。
package domain

import (
	"encoding/json"
	"time"
)

type AgentTask struct {
	ID           string          `json:"task_id"`
	AgentRunID   string          `json:"run_id"`
	TenantID     string          `json:"tenant_id"`
	IncidentID   string          `json:"incident_id"`
	Severity     string          `json:"severity"`
	Priority     int             `json:"priority"`
	TaskType     string          `json:"task_type"`
	Status       string          `json:"status"`
	Input        json.RawMessage `json:"input"`
	CurrentStage string          `json:"current_stage"`
	Attempt      int             `json:"attempt"`
	MaxAttempts  int             `json:"max_attempts"`
	AvailableAt  time.Time       `json:"available_at"`
	LeaseOwner   *string         `json:"lease_owner,omitempty"`
	LeaseUntil   *time.Time      `json:"lease_until,omitempty"`
	FencingToken int64           `json:"fencing_token"`
	Degradation  string          `json:"degradation_level"`
	HeartbeatAt  *time.Time      `json:"heartbeat_at,omitempty"`
	LastError    *string         `json:"last_error,omitempty"`
	DeadlineAt   time.Time       `json:"deadline_at"`
	CreatedAt    time.Time       `json:"created_at"`
	UpdatedAt    time.Time       `json:"updated_at"`
	FinishedAt   *time.Time      `json:"finished_at,omitempty"`
}

type AgentCheckpoint struct {
	ID             string          `json:"checkpoint_id"`
	AgentRunID     string          `json:"run_id"`
	TaskID         string          `json:"task_id"`
	Sequence       int64           `json:"sequence"`
	Stage          string          `json:"stage"`
	GraphVersion   string          `json:"graph_version"`
	SkillID        *string         `json:"skill_id,omitempty"`
	SkillVersion   *string         `json:"skill_version,omitempty"`
	ManifestSHA256 *string         `json:"manifest_sha256,omitempty"`
	State          json.RawMessage `json:"state"`
	StateSHA256    string          `json:"state_sha256"`
	CreatedAt      time.Time       `json:"created_at"`
}

type AgentTaskClaimInput struct {
	WorkerID     string `json:"worker_id"`
	LeaseSeconds int    `json:"lease_seconds"`
}

type AgentTaskHeartbeatInput struct {
	WorkerID     string `json:"worker_id"`
	LeaseSeconds int    `json:"lease_seconds"`
	FencingToken int64  `json:"fencing_token"`
}

type AgentCheckpointInput struct {
	WorkerID       string          `json:"worker_id"`
	FencingToken   int64           `json:"fencing_token"`
	Stage          string          `json:"stage"`
	GraphVersion   string          `json:"graph_version"`
	SkillID        *string         `json:"skill_id,omitempty"`
	SkillVersion   *string         `json:"skill_version,omitempty"`
	ManifestSHA256 *string         `json:"manifest_sha256,omitempty"`
	State          json.RawMessage `json:"state"`
}

type AgentTaskCompleteInput struct {
	WorkerID     string `json:"worker_id"`
	FencingToken int64  `json:"fencing_token"`
}

type AgentTaskFailInput struct {
	WorkerID     string `json:"worker_id"`
	FencingToken int64  `json:"fencing_token"`
	Error        string `json:"error"`
	Retryable    bool   `json:"retryable"`
}

type AgentTaskLease struct {
	Task       AgentTask        `json:"task"`
	Checkpoint *AgentCheckpoint `json:"checkpoint,omitempty"`
}
