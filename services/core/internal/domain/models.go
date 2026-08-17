// models.go 定义核心领域实体和状态转换契约。
package domain

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"
)

var (
	ErrNotFound     = errors.New("not found")
	ErrUnauthorized = errors.New("unauthorized")
	ErrForbidden    = errors.New("forbidden")
	ErrConflict     = errors.New("conflict")
	ErrInvalid      = errors.New("invalid input")
	ErrOverloaded   = errors.New("service overloaded")
)

type User struct {
	ID           string    `json:"id"`
	Email        string    `json:"email"`
	DisplayName  string    `json:"display_name"`
	PasswordHash string    `json:"-"`
	CreatedAt    time.Time `json:"created_at"`
	SystemRole   string    `json:"system_role"`
}

type ExecutionTask struct {
	ID          string             `json:"task_id"`
	ToolCallID  string             `json:"tool_call_id"`
	Status      string             `json:"status"`
	Attempt     int                `json:"attempt"`
	MaxAttempts int                `json:"max_attempts"`
	LeaseOwner  *string            `json:"lease_owner,omitempty"`
	LeaseUntil  *time.Time         `json:"lease_until,omitempty"`
	AvailableAt time.Time          `json:"available_at"`
	LastError   *string            `json:"last_error,omitempty"`
	CreatedAt   time.Time          `json:"created_at"`
	UpdatedAt   time.Time          `json:"updated_at"`
	FinishedAt  *time.Time         `json:"finished_at,omitempty"`
	Request     ExecuteToolRequest `json:"request"`
}
type ExecutionOutcome struct {
	Result    ExecuteToolResult `json:"result"`
	Error     string            `json:"error,omitempty"`
	Unknown   bool              `json:"unknown"`
	Retryable bool              `json:"retryable"`
}

type Incident struct {
	ID               string     `json:"id"`
	RoomID           string     `json:"room_id"`
	Title            string     `json:"title"`
	Severity         string     `json:"severity"`
	Status           string     `json:"status"`
	ServiceName      string     `json:"service_name"`
	Environment      string     `json:"environment"`
	AlertFingerprint *string    `json:"alert_fingerprint,omitempty"`
	CommanderID      *string    `json:"commander_id,omitempty"`
	Version          int64      `json:"version"`
	LastSeq          int64      `json:"last_seq"`
	StartedAt        time.Time  `json:"started_at"`
	ResolvedAt       *time.Time `json:"resolved_at,omitempty"`
	CreatedAt        time.Time  `json:"created_at"`
	UpdatedAt        time.Time  `json:"updated_at"`
}

type CreateIncidentInput struct {
	Title            string  `json:"title"`
	Severity         string  `json:"severity"`
	ServiceName      string  `json:"service_name"`
	Environment      string  `json:"environment"`
	AlertFingerprint *string `json:"alert_fingerprint,omitempty"`
}

// TeamAssignment 是 Incident 创建时固化的路由结果。规则后续变化不会偷偷改写历史归属。
type TeamAssignment struct {
	IncidentID    string          `json:"incident_id"`
	TenantID      string          `json:"tenant_id"`
	OwnerTeamID   string          `json:"owner_team_id"`
	TeamSlug      string          `json:"team_slug"`
	TeamName      string          `json:"team_name"`
	RoutingRule   *string         `json:"routing_rule_id,omitempty"`
	RoutingReason json.RawMessage `json:"routing_reason"`
	AssignedAt    time.Time       `json:"assigned_at"`
}

// IncidentParticipant 是持久化成员事实；在线 Presence 不能替代它参与授权判断。
type IncidentParticipant struct {
	IncidentID  string    `json:"incident_id"`
	UserID      string    `json:"user_id"`
	Email       string    `json:"email"`
	DisplayName string    `json:"display_name"`
	Role        string    `json:"role"`
	Source      string    `json:"source"`
	InvitedBy   *string   `json:"invited_by,omitempty"`
	JoinedAt    time.Time `json:"joined_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type ParticipantInput struct {
	UserID string `json:"user_id"`
	Role   string `json:"role"`
}

type ParticipantRoleInput struct {
	Role string `json:"role"`
}

type IncidentCollaboration struct {
	Assignment   TeamAssignment        `json:"assignment"`
	Participants []IncidentParticipant `json:"participants"`
	Agents       []IncidentAgent       `json:"agents"`
}

type IncidentAgent struct {
	AgentKey    string    `json:"agent_key"`
	DisplayName string    `json:"display_name"`
	Role        string    `json:"role"`
	JoinedAt    time.Time `json:"joined_at"`
}

type MessageInput struct {
	ClientMessageID string `json:"client_message_id"`
	Content         string `json:"content"`
}

type RoomEvent struct {
	ID              string          `json:"event_id"`
	RoomID          string          `json:"room_id"`
	RoomSeq         int64           `json:"room_seq"`
	EventType       string          `json:"event_type"`
	ActorType       string          `json:"actor_type"`
	ActorID         *string         `json:"actor_id,omitempty"`
	ActorName       *string         `json:"actor_name,omitempty"`
	ClientMessageID *string         `json:"client_message_id,omitempty"`
	Payload         json.RawMessage `json:"payload"`
	TraceID         *string         `json:"trace_id,omitempty"`
	CreatedAt       time.Time       `json:"created_at"`
}

type AgentRun struct {
	ID            string          `json:"run_id"`
	IncidentID    string          `json:"incident_id"`
	Status        string          `json:"status"`
	CurrentStep   string          `json:"current_step"`
	Model         string          `json:"model"`
	PromptVersion string          `json:"prompt_version"`
	DeadlineAt    time.Time       `json:"deadline_at"`
	TokenBudget   int             `json:"token_budget"`
	StepBudget    int             `json:"step_budget"`
	Result        json.RawMessage `json:"result,omitempty"`
	ErrorMessage  *string         `json:"error_message,omitempty"`
	StartedAt     time.Time       `json:"started_at"`
	FinishedAt    *time.Time      `json:"finished_at,omitempty"`
	CreatedAt     time.Time       `json:"created_at"`
	UpdatedAt     time.Time       `json:"updated_at"`
}

type AgentStep struct {
	ID         string          `json:"id"`
	AgentRunID string          `json:"agent_run_id"`
	StepKey    string          `json:"step_key"`
	AgentName  string          `json:"agent_name"`
	StepType   string          `json:"step_type"`
	Status     string          `json:"status"`
	Summary    string          `json:"summary"`
	Output     json.RawMessage `json:"output"`
	OccurredAt time.Time       `json:"occurred_at"`
	CreatedAt  time.Time       `json:"created_at"`
}

type AgentStepInput struct {
	TaskID       string          `json:"task_id"`
	FencingToken int64           `json:"fencing_token"`
	StepKey      string          `json:"step_key"`
	AgentName    string          `json:"agent_name"`
	StepType     string          `json:"step_type"`
	Status       string          `json:"status"`
	Summary      string          `json:"summary"`
	Output       json.RawMessage `json:"output"`
	OccurredAt   time.Time       `json:"occurred_at"`
}

type ToolCall struct {
	ID             string          `json:"tool_call_id"`
	AgentRunID     string          `json:"agent_run_id"`
	IncidentID     string          `json:"incident_id"`
	ToolName       string          `json:"tool_name"`
	Arguments      json.RawMessage `json:"arguments"`
	RiskLevel      string          `json:"risk_level"`
	IdempotencyKey string          `json:"idempotency_key"`
	Status         string          `json:"status"`
	Result         json.RawMessage `json:"result,omitempty"`
	ErrorCode      *string         `json:"error_code,omitempty"`
	StartedAt      *time.Time      `json:"started_at,omitempty"`
	FinishedAt     *time.Time      `json:"finished_at,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
}

type Approval struct {
	ID          string     `json:"approval_id"`
	ToolCallID  string     `json:"tool_call_id"`
	Status      string     `json:"status"`
	RequestedBy string     `json:"requested_by"`
	DecidedBy   *string    `json:"decided_by,omitempty"`
	Reason      *string    `json:"reason,omitempty"`
	ExpiresAt   time.Time  `json:"expires_at"`
	DecidedAt   *time.Time `json:"decided_at,omitempty"`
	Version     int64      `json:"version"`
	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
}

// ActionProposal 是 Agent 生成、Core 审批的不可变动作快照。它不是执行授权，
// proposal_hash 绑定了目标、参数、证据和过期时间，修改任一字段都必须生成新版本。
type ActionProposal struct {
	ProposalID      string          `json:"proposal_id"`
	Version         int             `json:"version"`
	ProposalHash    string          `json:"proposal_hash"`
	ActionType      string          `json:"action_type"`
	Target          string          `json:"target"`
	Environment     string          `json:"environment"`
	Parameters      json.RawMessage `json:"parameters"`
	EvidenceIDs     []string        `json:"evidence_ids"`
	ExpectedOutcome string          `json:"expected_outcome"`
	RiskLevel       string          `json:"risk_level"`
	Preconditions   []string        `json:"preconditions"`
	RollbackPlan    string          `json:"rollback_plan"`
	ExpiresAt       time.Time       `json:"expires_at"`
}

type Remediation struct {
	ToolCall ToolCall       `json:"tool_call"`
	Approval Approval       `json:"approval"`
	Proposal ActionProposal `json:"proposal"`
}

type ApprovalDecisionInput struct {
	Decision        string  `json:"decision"`
	ExpectedVersion int64   `json:"expected_version"`
	Reason          string  `json:"reason"`
	ProposalHash    *string `json:"proposal_hash,omitempty"`
}

type ExecuteToolRequest struct {
	ToolCallID     string          `json:"tool_call_id"`
	ToolName       string          `json:"tool_name"`
	Arguments      json.RawMessage `json:"arguments"`
	IdempotencyKey string          `json:"idempotency_key"`
}

type ExecuteToolResult struct {
	ExecutionID string          `json:"execution_id"`
	Status      string          `json:"status"`
	Replayed    bool            `json:"replayed"`
	Output      json.RawMessage `json:"output"`
}

// CalculateActionProposalHash 对提案的业务字段做稳定哈希，审批和恢复都使用同一算法。
func CalculateActionProposalHash(proposal ActionProposal) string {
	evidenceIDs := append([]string(nil), proposal.EvidenceIDs...)
	sort.Strings(evidenceIDs)
	payload := map[string]any{
		"proposal_id": proposal.ProposalID, "version": proposal.Version, "action_type": proposal.ActionType,
		"target": proposal.Target, "environment": proposal.Environment, "parameters": proposal.Parameters,
		"evidence_ids": evidenceIDs, "expected_outcome": proposal.ExpectedOutcome, "risk_level": proposal.RiskLevel,
		"preconditions": proposal.Preconditions, "rollback_plan": proposal.RollbackPlan,
		"expires_at": proposal.ExpiresAt.UTC().Format(time.RFC3339Nano),
	}
	encoded, _ := json.Marshal(payload)
	sum := sha256.Sum256(encoded)
	return fmt.Sprintf("%x", sum[:])
}

// ActionExecutionIdempotencyKey 将一个版本化提案映射为跨 Core/Executor 的稳定幂等键。
func ActionExecutionIdempotencyKey(proposal ActionProposal) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%d|%s|%s", proposal.ProposalID, proposal.Version, proposal.ActionType, proposal.Target)))
	return fmt.Sprintf("proposal:%x", sum[:])
}

// NextActionProposal 生成修改参数后的新版本；旧版本哈希和审批永远不会被复用。
func NextActionProposal(previous ActionProposal, parameters json.RawMessage) ActionProposal {
	next := previous
	next.Version++
	next.Parameters = parameters
	next.ProposalHash = CalculateActionProposalHash(next)
	return next
}

var transitions = map[string]map[string]bool{
	"TRIGGERED":     {"INVESTIGATING": true, "CLOSED": true},
	"INVESTIGATING": {"MITIGATING": true, "MONITORING": true, "RESOLVED": true, "CLOSED": true},
	"MITIGATING":    {"INVESTIGATING": true, "MONITORING": true, "RESOLVED": true},
	"MONITORING":    {"INVESTIGATING": true, "MITIGATING": true, "RESOLVED": true},
	"RESOLVED":      {"INVESTIGATING": true, "CLOSED": true},
	"CLOSED":        {},
}

// CanTransition 判断 Incident 状态机是否允许 from→to，阻止非法生命周期跃迁。
func CanTransition(from, to string) bool {
	return transitions[from][to]
}

// ValidSeverity 校验严重级别是否为 SEV1–SEV4，作为创建与告警入口的共同约束。
func ValidSeverity(value string) bool {
	switch value {
	case "SEV1", "SEV2", "SEV3", "SEV4":
		return true
	default:
		return false
	}
}

// ValidateIncidentInput 校验创建 Incident 的必填字段与严重级别，拒绝无法路由的脏数据。
func ValidateIncidentInput(input CreateIncidentInput) error {
	if len(input.Title) < 3 || len(input.Title) > 200 || !ValidSeverity(input.Severity) ||
		input.ServiceName == "" || input.Environment == "" {
		return ErrInvalid
	}
	return nil
}
