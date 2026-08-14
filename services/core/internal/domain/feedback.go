// feedback.go 定义 Agent Run 和评测使用的人工反馈模型。
package domain

import (
	"encoding/json"
	"time"
)

var FailureCategories = map[string]bool{"SKILL_SELECTION_ERROR": true, "TOOL_SELECTION_ERROR": true, "TOOL_ARGUMENT_ERROR": true, "RETRIEVAL_MISS": true, "EVIDENCE_CONFLICT_MISHANDLED": true, "UNSUPPORTED_DIAGNOSIS": true, "UNSAFE_PROPOSAL": true, "BUDGET_EXCEEDED": true, "RUNTIME_FAILURE": true, "EXECUTION_UNKNOWN_OUTCOME": true, "VERIFICATION_FALSE_POSITIVE": true, "VERIFICATION_FALSE_NEGATIVE": true}

type FeedbackInput struct {
	Source          string   `json:"source"`
	Label           string   `json:"label"`
	FailureCategory *string  `json:"failure_category,omitempty"`
	Comment         string   `json:"comment"`
	EvidenceRefs    []string `json:"evidence_refs"`
}
type Feedback struct {
	ID    string `json:"id"`
	RunID string `json:"run_id"`
	FeedbackInput
	CreatedBy *string   `json:"created_by,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}
type ArtifactReleaseInput struct {
	ArtifactType    string          `json:"artifact_type"`
	ArtifactID      string          `json:"artifact_id"`
	Version         string          `json:"version"`
	SHA256          string          `json:"sha256"`
	BaselineVersion *string         `json:"baseline_version,omitempty"`
	CandidateDiff   json.RawMessage `json:"candidate_diff"`
}
type ArtifactTransitionInput struct {
	TargetStatus      string          `json:"target_status"`
	EvalReportRef     *string         `json:"eval_report_ref,omitempty"`
	ValidationMetrics json.RawMessage `json:"validation_metrics,omitempty"`
	HoldoutMetrics    json.RawMessage `json:"holdout_metrics,omitempty"`
	Approve           bool            `json:"approve"`
}
type ArtifactRelease struct {
	ID string `json:"id"`
	ArtifactReleaseInput
	Status            string          `json:"status"`
	EvalReportRef     *string         `json:"eval_report_ref,omitempty"`
	ValidationMetrics json.RawMessage `json:"validation_metrics"`
	HoldoutMetrics    json.RawMessage `json:"holdout_metrics"`
	ApprovedBy        *string         `json:"approved_by,omitempty"`
	CreatedBy         string          `json:"created_by"`
	CreatedAt         time.Time       `json:"created_at"`
	ActivatedAt       *time.Time      `json:"activated_at,omitempty"`
}

// CanArtifactTransition 判断制品发布状态机是否允许跃迁，把评测报告与人工审批作为门禁。
func CanArtifactTransition(from, to string, hasReport, safe, approved bool) bool {
	switch {
	case from == "CANDIDATE" && to == "VALIDATED":
		return hasReport && safe
	case from == "VALIDATED" && to == "SHADOW":
		return hasReport && safe
	case from == "SHADOW" && to == "ACTIVE":
		return hasReport && safe && approved
	case to == "REJECTED" && (from == "CANDIDATE" || from == "VALIDATED" || from == "SHADOW"):
		return true
	case from == "ACTIVE" && to == "ROLLED_BACK":
		return approved
	default:
		return false
	}
}
