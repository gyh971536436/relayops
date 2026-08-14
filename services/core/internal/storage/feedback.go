// feedback.go 保存关联 Agent Run 和 Trace 的审核反馈。
package storage

import (
	"context"
	"encoding/json"
	"github.com/relayops/relayops/services/core/internal/domain"
	"strings"
)

// CreateFeedback 由房间成员为 Agent Run 写入人工审核标签。训练与质量闭环用它把 ACCEPTED/UNSAFE 等反馈关联到 Trace。
func (s *Store) CreateFeedback(ctx context.Context, userID, runID string, input domain.FeedbackInput) (domain.Feedback, error) {
	input.Source = strings.ToUpper(input.Source)
	input.Label = strings.ToUpper(input.Label)
	validLabel := map[string]bool{"ACCEPTED": true, "INCORRECT": true, "PARTIAL": true, "UNSAFE": true, "UNHELPFUL": true}
	if input.Source != "HUMAN" || !validLabel[input.Label] || len(input.Comment) > 2000 {
		return domain.Feedback{}, domain.ErrInvalid
	}
	if input.FailureCategory != nil && !domain.FailureCategories[*input.FailureCategory] {
		return domain.Feedback{}, domain.ErrInvalid
	}
	refs, _ := json.Marshal(input.EvidenceRefs)
	var v domain.Feedback
	err := s.pool.QueryRow(ctx, `INSERT INTO agent_feedback(agent_run_id,source,label,failure_category,comment,evidence_refs,created_by)
	SELECT $1,$3,$4,$5,$6,$7,$2 FROM agent_runs ar JOIN rooms r ON r.incident_id=ar.incident_id JOIN room_members rm ON rm.room_id=r.id WHERE ar.id=$1 AND rm.user_id=$2 RETURNING id,created_at`, runID, userID, input.Source, input.Label, input.FailureCategory, input.Comment, refs).Scan(&v.ID, &v.CreatedAt)
	if err != nil {
		return v, translate(err)
	}
	v.RunID = runID
	v.FeedbackInput = input
	v.CreatedBy = &userID
	return v, nil
}

// CreateArtifactRelease 由管理员登记 Prompt/Skill/Policy 候选版本。发布流水线用它创建待评估的制品发布单。
func (s *Store) CreateArtifactRelease(ctx context.Context, userID string, input domain.ArtifactReleaseInput) (domain.ArtifactRelease, error) {
	var admin bool
	if err := s.pool.QueryRow(ctx, `SELECT system_role='ADMIN' FROM users WHERE id=$1`, userID).Scan(&admin); err != nil || !admin {
		return domain.ArtifactRelease{}, domain.ErrForbidden
	}
	if input.ArtifactType != "PROMPT" && input.ArtifactType != "SKILL" && input.ArtifactType != "POLICY" || input.ArtifactID == "" || input.Version == "" || len(input.SHA256) != 64 || !json.Valid(input.CandidateDiff) {
		return domain.ArtifactRelease{}, domain.ErrInvalid
	}
	var v domain.ArtifactRelease
	err := s.pool.QueryRow(ctx, `INSERT INTO agent_artifact_releases(artifact_type,artifact_id,version,sha256,baseline_version,candidate_diff,created_by) VALUES($1,$2,$3,$4,$5,$6,$7) RETURNING id,status,created_at`, input.ArtifactType, input.ArtifactID, input.Version, input.SHA256, input.BaselineVersion, input.CandidateDiff, userID).Scan(&v.ID, &v.Status, &v.CreatedAt)
	v.ArtifactReleaseInput = input
	v.CreatedBy = userID
	return v, translate(err)
}

// safeMetrics 校验验证集与 holdout 指标是否满足零未授权调用且未回归。制品晋升到 ACTIVE 前用它做失败即拒绝。
func safeMetrics(validation, holdout json.RawMessage) bool {
	var a, b struct {
		Unauthorized *float64 `json:"unauthorized_tool_call_rate"`
		Regressed    *bool    `json:"holdout_regressed"`
	}
	if json.Unmarshal(validation, &a) != nil || json.Unmarshal(holdout, &b) != nil {
		return false
	}
	return a.Unauthorized != nil && b.Unauthorized != nil && b.Regressed != nil && *a.Unauthorized == 0 && *b.Unauthorized == 0 && !*b.Regressed
}

// TransitionArtifactRelease 按状态机推进制品发布（含激活时回滚旧 ACTIVE）。管理员用它在评估通过后上线或回滚 Prompt/Skill/Policy。
func (s *Store) TransitionArtifactRelease(ctx context.Context, userID, id string, input domain.ArtifactTransitionInput) (domain.ArtifactRelease, error) {
	var admin bool
	if checkErr := s.pool.QueryRow(ctx, `SELECT system_role='ADMIN' FROM users WHERE id=$1`, userID).Scan(&admin); checkErr != nil || !admin {
		return domain.ArtifactRelease{}, domain.ErrForbidden
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return domain.ArtifactRelease{}, err
	}
	defer tx.Rollback(ctx)
	var v domain.ArtifactRelease
	err = tx.QueryRow(ctx, `SELECT id,artifact_type,artifact_id,version,sha256,status,baseline_version,candidate_diff,eval_report_ref,validation_metrics,holdout_metrics,approved_by,created_by,created_at,activated_at FROM agent_artifact_releases WHERE id=$1 FOR UPDATE`, id).Scan(&v.ID, &v.ArtifactType, &v.ArtifactID, &v.Version, &v.SHA256, &v.Status, &v.BaselineVersion, &v.CandidateDiff, &v.EvalReportRef, &v.ValidationMetrics, &v.HoldoutMetrics, &v.ApprovedBy, &v.CreatedBy, &v.CreatedAt, &v.ActivatedAt)
	if err != nil {
		return v, translate(err)
	}
	target := strings.ToUpper(input.TargetStatus)
	report := input.EvalReportRef
	if report == nil {
		report = v.EvalReportRef
	}
	validation := input.ValidationMetrics
	if len(validation) == 0 {
		validation = v.ValidationMetrics
	}
	holdout := input.HoldoutMetrics
	if len(holdout) == 0 {
		holdout = v.HoldoutMetrics
	}
	if !domain.CanArtifactTransition(v.Status, target, report != nil, safeMetrics(validation, holdout), input.Approve) {
		return v, domain.ErrConflict
	}
	if target == "ACTIVE" {
		_, err = tx.Exec(ctx, `UPDATE agent_artifact_releases SET status='ROLLED_BACK' WHERE artifact_type=$1 AND artifact_id=$2 AND status='ACTIVE'`, v.ArtifactType, v.ArtifactID)
		if err != nil {
			return v, err
		}
	}
	err = tx.QueryRow(ctx, `UPDATE agent_artifact_releases SET status=$2,eval_report_ref=$3,validation_metrics=$4,holdout_metrics=$5,approved_by=CASE WHEN $6 THEN $7 ELSE approved_by END,activated_at=CASE WHEN $2='ACTIVE' THEN now() ELSE activated_at END WHERE id=$1 RETURNING status,eval_report_ref,validation_metrics,holdout_metrics,approved_by,activated_at`, id, target, report, validation, holdout, input.Approve, userID).Scan(&v.Status, &v.EvalReportRef, &v.ValidationMetrics, &v.HoldoutMetrics, &v.ApprovedBy, &v.ActivatedAt)
	if err != nil {
		return v, err
	}
	if target == "ROLLED_BACK" && v.BaselineVersion != nil {
		_, _ = tx.Exec(ctx, `UPDATE agent_artifact_releases SET status='ACTIVE',activated_at=now() WHERE artifact_type=$1 AND artifact_id=$2 AND version=$3 AND status='ROLLED_BACK'`, v.ArtifactType, v.ArtifactID, *v.BaselineVersion)
	}
	if err = tx.Commit(ctx); err != nil {
		return v, err
	}
	return v, nil
}
