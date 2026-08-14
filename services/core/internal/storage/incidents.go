// incidents.go 管理 Incident、Room 成员关系和乐观锁状态转换。
package storage

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"
	"github.com/relayops/relayops/services/core/internal/domain"
)

// CreateIncident 手动创建 Incident、Room 并完成团队路由。值班人员在没有告警管道时用它打开作战房间。
func (s *Store) CreateIncident(ctx context.Context, commanderID string, input domain.CreateIncidentInput) (domain.Incident, []domain.RoomEvent, error) {
	if err := domain.ValidateIncidentInput(input); err != nil {
		return domain.Incident{}, nil, err
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.Incident{}, nil, err
	}
	defer tx.Rollback(ctx)

	var incident domain.Incident
	err = tx.QueryRow(ctx, `INSERT INTO incidents(tenant_id,title,severity,service_name,environment,alert_fingerprint,commander_id)
		VALUES('default',$1,$2,$3,$4,$5,$6)
		RETURNING id,title,severity,status,service_name,environment,alert_fingerprint,commander_id,version,started_at,resolved_at,created_at,updated_at`,
		input.Title, input.Severity, input.ServiceName, input.Environment, input.AlertFingerprint, commanderID).
		Scan(&incident.ID, &incident.Title, &incident.Severity, &incident.Status, &incident.ServiceName, &incident.Environment,
			&incident.AlertFingerprint, &incident.CommanderID, &incident.Version, &incident.StartedAt, &incident.ResolvedAt, &incident.CreatedAt, &incident.UpdatedAt)
	if err != nil {
		return domain.Incident{}, nil, translate(err)
	}
	if err = tx.QueryRow(ctx, `INSERT INTO rooms(incident_id) VALUES($1) RETURNING id,last_seq`, incident.ID).Scan(&incident.RoomID, &incident.LastSeq); err != nil {
		return domain.Incident{}, nil, err
	}
	routed, err := assignIncidentTx(ctx, tx, "default", incident, commanderID)
	if err != nil {
		return domain.Incident{}, nil, err
	}
	payload, _ := json.Marshal(map[string]any{"title": incident.Title, "severity": incident.Severity, "service_name": incident.ServiceName, "environment": incident.Environment})
	event, err := appendEventTx(ctx, tx, incident.RoomID, "incident.created", "SYSTEM", nil, nil, payload)
	if err != nil {
		return domain.Incident{}, nil, err
	}
	incident.LastSeq = event.RoomSeq
	if err = tx.Commit(ctx); err != nil {
		return domain.Incident{}, nil, err
	}
	return incident, []domain.RoomEvent{routed, event}, nil
}

// ListIncidents 列出当前用户作为房间成员可见的 Incident。首页列表只返回已授权的作战房间。
func (s *Store) ListIncidents(ctx context.Context, userID string, limit int) ([]domain.Incident, error) {
	if limit < 1 || limit > 100 {
		limit = 50
	}
	rows, err := s.pool.Query(ctx, `SELECT i.id,r.id,i.title,i.severity,i.status,i.service_name,i.environment,
		i.alert_fingerprint,i.commander_id,i.version,r.last_seq,i.started_at,i.resolved_at,i.created_at,i.updated_at
		FROM incidents i JOIN rooms r ON r.incident_id=i.id JOIN room_members rm ON rm.room_id=r.id
		WHERE rm.user_id=$1 ORDER BY i.created_at DESC LIMIT $2`, userID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	incidents := make([]domain.Incident, 0)
	for rows.Next() {
		var i domain.Incident
		if err := rows.Scan(&i.ID, &i.RoomID, &i.Title, &i.Severity, &i.Status, &i.ServiceName, &i.Environment, &i.AlertFingerprint,
			&i.CommanderID, &i.Version, &i.LastSeq, &i.StartedAt, &i.ResolvedAt, &i.CreatedAt, &i.UpdatedAt); err != nil {
			return nil, err
		}
		incidents = append(incidents, i)
	}
	return incidents, rows.Err()
}

// GetIncident 按 ID 读取房间成员可见的 Incident。详情页与状态变更后回读都依赖它。
func (s *Store) GetIncident(ctx context.Context, userID, incidentID string) (domain.Incident, error) {
	var i domain.Incident
	err := s.pool.QueryRow(ctx, `SELECT i.id,r.id,i.title,i.severity,i.status,i.service_name,i.environment,
		i.alert_fingerprint,i.commander_id,i.version,r.last_seq,i.started_at,i.resolved_at,i.created_at,i.updated_at
		FROM incidents i JOIN rooms r ON r.incident_id=i.id JOIN room_members rm ON rm.room_id=r.id
		WHERE i.id=$1 AND rm.user_id=$2`, incidentID, userID).
		Scan(&i.ID, &i.RoomID, &i.Title, &i.Severity, &i.Status, &i.ServiceName, &i.Environment, &i.AlertFingerprint,
			&i.CommanderID, &i.Version, &i.LastSeq, &i.StartedAt, &i.ResolvedAt, &i.CreatedAt, &i.UpdatedAt)
	return i, translate(err)
}

// TransitionIncident 在乐观锁与合法状态机下变更 Incident 状态。解决/关闭时取消待升级，并向房间写入 incident.status_changed。
func (s *Store) TransitionIncident(ctx context.Context, userID, incidentID, target string, expectedVersion int64) (domain.Incident, domain.RoomEvent, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.Incident{}, domain.RoomEvent{}, err
	}
	defer tx.Rollback(ctx)
	var current, roomID string
	var version int64
	err = tx.QueryRow(ctx, `SELECT i.status,i.version,r.id FROM incidents i JOIN rooms r ON r.incident_id=i.id
		JOIN incident_participants p ON p.incident_id=i.id WHERE i.id=$1 AND p.user_id=$2
		AND p.role IN('COMMANDER','RESPONDER') FOR UPDATE OF i`, incidentID, userID).Scan(&current, &version, &roomID)
	if err != nil {
		return domain.Incident{}, domain.RoomEvent{}, translate(err)
	}
	if version != expectedVersion || !domain.CanTransition(current, target) {
		return domain.Incident{}, domain.RoomEvent{}, domain.ErrConflict
	}
	resolved := target == "RESOLVED" || target == "CLOSED"
	_, err = tx.Exec(ctx, `UPDATE incidents SET status=$1,version=version+1,updated_at=now(),
		resolved_at=CASE WHEN $2 THEN COALESCE(resolved_at,now()) ELSE NULL END WHERE id=$3`, target, resolved, incidentID)
	if err != nil {
		return domain.Incident{}, domain.RoomEvent{}, err
	}
	if resolved {
		if _, err = tx.Exec(ctx, `UPDATE incident_escalations SET status='CANCELLED' WHERE incident_id=$1 AND status='PENDING'`, incidentID); err != nil {
			return domain.Incident{}, domain.RoomEvent{}, err
		}
	}
	payload, _ := json.Marshal(map[string]any{"from": current, "to": target})
	actor := userID
	event, err := appendEventTx(ctx, tx, roomID, "incident.status_changed", "USER", &actor, nil, payload)
	if err != nil {
		return domain.Incident{}, domain.RoomEvent{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return domain.Incident{}, domain.RoomEvent{}, err
	}
	incident, err := s.GetIncident(ctx, userID, incidentID)
	return incident, event, err
}

// EnsureDemoIncident 在空库时创建一条演示 SEV1 Incident。本地启动用它保证演示账号立刻能进入作战房间。
func (s *Store) EnsureDemoIncident(ctx context.Context, userID string) error {
	var count int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM incidents`).Scan(&count); err != nil || count > 0 {
		return err
	}
	fingerprint := "demo:order-service:release-regression"
	_, _, err := s.CreateIncident(ctx, userID, domain.CreateIncidentInput{Title: "order-service 错误率异常", Severity: "SEV1", ServiceName: "order-service", Environment: "staging", AlertFingerprint: &fingerprint})
	return err
}
