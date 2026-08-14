// alerts.go 幂等接收告警，并将告警映射到 Incident。
package storage

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/relayops/relayops/services/core/internal/domain"
)

const alertColumns = `a.id,a.source,a.fingerprint,a.status,a.service_name,a.environment,a.severity,a.title,
	a.labels_json,a.annotations_json,a.raw_payload_json,a.incident_id,a.first_seen_at,a.last_seen_at,
	a.resolved_at,a.created_at,a.updated_at`

// scanAlert 将查询行映射为 Alert。告警摄入事务在提交前用它回读最终告警快照。
func scanAlert(row pgx.Row) (domain.Alert, error) {
	var alert domain.Alert
	err := row.Scan(&alert.ID, &alert.Source, &alert.Fingerprint, &alert.Status, &alert.ServiceName,
		&alert.Environment, &alert.Severity, &alert.Title, &alert.Labels, &alert.Annotations,
		&alert.RawPayload, &alert.IncidentID, &alert.FirstSeenAt, &alert.LastSeenAt,
		&alert.ResolvedAt, &alert.CreatedAt, &alert.UpdatedAt)
	return alert, err
}

// createAlertIncidentTx 在同一事务中创建 Incident、Room 并完成团队路由。告警首次 FIRING 或已关闭后再触发时，用它打开新的作战房间。
func createAlertIncidentTx(ctx context.Context, tx pgx.Tx, commanderID, tenantID string, input domain.AlertInput) (domain.Incident, []domain.RoomEvent, error) {
	fingerprint := input.Source + ":" + input.Fingerprint
	var incident domain.Incident
	err := tx.QueryRow(ctx, `INSERT INTO incidents(tenant_id,title,severity,service_name,environment,alert_fingerprint,commander_id)
		VALUES($1,$2,$3,$4,$5,$6,$7)
		RETURNING id,title,severity,status,service_name,environment,alert_fingerprint,commander_id,version,
		started_at,resolved_at,created_at,updated_at`, tenantID, input.Title, input.Severity, input.ServiceName,
		input.Environment, fingerprint, commanderID).Scan(
		&incident.ID, &incident.Title, &incident.Severity, &incident.Status, &incident.ServiceName,
		&incident.Environment, &incident.AlertFingerprint, &incident.CommanderID, &incident.Version,
		&incident.StartedAt, &incident.ResolvedAt, &incident.CreatedAt, &incident.UpdatedAt)
	if err != nil {
		return domain.Incident{}, nil, translate(err)
	}
	if err = tx.QueryRow(ctx, `INSERT INTO rooms(incident_id) VALUES($1) RETURNING id,last_seq`, incident.ID).
		Scan(&incident.RoomID, &incident.LastSeq); err != nil {
		return domain.Incident{}, nil, err
	}
	routed, err := assignIncidentTx(ctx, tx, tenantID, incident, commanderID)
	if err != nil {
		return domain.Incident{}, nil, err
	}
	payload, _ := json.Marshal(map[string]any{
		"title": incident.Title, "severity": incident.Severity, "service_name": incident.ServiceName,
		"environment": incident.Environment, "source": input.Source, "fingerprint": input.Fingerprint,
	})
	event, err := appendEventTx(ctx, tx, incident.RoomID, "incident.created", "SYSTEM", nil, nil, payload)
	if err != nil {
		return domain.Incident{}, nil, err
	}
	incident.LastSeq = event.RoomSeq
	return incident, []domain.RoomEvent{routed, event}, nil
}

// IngestAlert 原子持久化告警和房间时间线。重复 FIRING 投递只更新 last_seen_at，
// 不会创建重复 Incident 或事件。
func (s *Store) IngestAlert(ctx context.Context, commanderID string, raw domain.AlertInput) (domain.AlertIngestResult, error) {
	return s.IngestAlertForTenant(ctx, commanderID, "default", raw)
}

// IngestAlertForTenant 让同步入口也按配置租户参与团队路由；旧调用保留 default 兼容语义。
func (s *Store) IngestAlertForTenant(ctx context.Context, commanderID, tenantID string, raw domain.AlertInput) (domain.AlertIngestResult, error) {
	input := domain.NormalizeAlertInput(raw)
	if commanderID == "" || strings.TrimSpace(tenantID) == "" || domain.ValidateAlertInput(input) != nil {
		return domain.AlertIngestResult{}, domain.ErrInvalid
	}
	labels, err := json.Marshal(input.Labels)
	if err != nil {
		return domain.AlertIngestResult{}, domain.ErrInvalid
	}
	annotations, err := json.Marshal(input.Annotations)
	if err != nil {
		return domain.AlertIngestResult{}, domain.ErrInvalid
	}
	rawPayload, err := json.Marshal(input)
	if err != nil || len(rawPayload) > domain.MaxAlertPayloadBytes {
		return domain.AlertIngestResult{}, domain.ErrInvalid
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.AlertIngestResult{}, err
	}
	defer tx.Rollback(ctx)
	result, err := ingestAlertTx(ctx, tx, commanderID, tenantID, input, labels, annotations, rawPayload)
	if err != nil {
		return domain.AlertIngestResult{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return domain.AlertIngestResult{}, err
	}
	return result, nil
}

// ingestAlertTx 让同步 HTTP 入口和异步 Normalized Consumer 共享完全相同的事务语义。
func ingestAlertTx(ctx context.Context, tx pgx.Tx, commanderID, tenantID string, input domain.AlertInput, labels, annotations, rawPayload []byte) (domain.AlertIngestResult, error) {
	var existingID, existingStatus, existingIncidentID, incidentStatus, roomID string
	err := tx.QueryRow(ctx, `SELECT a.id,a.status,a.incident_id,i.status,r.id FROM alerts a
		JOIN incidents i ON i.id=a.incident_id JOIN rooms r ON r.incident_id=i.id
		WHERE a.tenant_id=$1 AND a.source=$2 AND a.fingerprint=$3 FOR UPDATE OF a`, tenantID, input.Source, input.Fingerprint).
		Scan(&existingID, &existingStatus, &existingIncidentID, &incidentStatus, &roomID)
	found := err == nil
	if err != nil && err != pgx.ErrNoRows {
		return domain.AlertIngestResult{}, err
	}
	if !found && input.Status == "RESOLVED" {
		return domain.AlertIngestResult{}, domain.ErrConflict
	}

	createdIncident := !found || ((incidentStatus == "RESOLVED" || incidentStatus == "CLOSED") && input.Status == "FIRING")
	var incident domain.Incident
	events := make([]domain.RoomEvent, 0, 2)
	if createdIncident {
		incident, events, err = createAlertIncidentTx(ctx, tx, commanderID, tenantID, input)
		if err != nil {
			return domain.AlertIngestResult{}, err
		}
		existingIncidentID, roomID = incident.ID, incident.RoomID
	} else {
		err = tx.QueryRow(ctx, `SELECT i.id,r.id,i.title,i.severity,i.status,i.service_name,i.environment,
			i.alert_fingerprint,i.commander_id,i.version,r.last_seq,i.started_at,i.resolved_at,i.created_at,i.updated_at
			FROM incidents i JOIN rooms r ON r.incident_id=i.id WHERE i.id=$1`, existingIncidentID).Scan(
			&incident.ID, &incident.RoomID, &incident.Title, &incident.Severity, &incident.Status,
			&incident.ServiceName, &incident.Environment, &incident.AlertFingerprint, &incident.CommanderID,
			&incident.Version, &incident.LastSeq, &incident.StartedAt, &incident.ResolvedAt,
			&incident.CreatedAt, &incident.UpdatedAt)
		if err != nil {
			return domain.AlertIngestResult{}, translate(err)
		}
	}

	changed := createdIncident || existingStatus != input.Status
	if !found {
		_, err = tx.Exec(ctx, `INSERT INTO alerts(tenant_id,source,fingerprint,status,service_name,environment,severity,title,
			labels_json,annotations_json,raw_payload_json,incident_id,resolved_at)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,CASE WHEN $4='RESOLVED' THEN now() END)`,
			tenantID, input.Source, input.Fingerprint, input.Status, input.ServiceName, input.Environment, input.Severity,
			input.Title, labels, annotations, rawPayload, incident.ID)
	} else {
		_, err = tx.Exec(ctx, `UPDATE alerts SET status=$4,service_name=$5,environment=$6,severity=$7,title=$8,
			labels_json=$9,annotations_json=$10,raw_payload_json=$11,incident_id=$12,
			first_seen_at=CASE WHEN incident_id<>$12 THEN now() ELSE first_seen_at END,
			last_seen_at=now(),resolved_at=CASE WHEN $4='RESOLVED' THEN now() ELSE NULL END,updated_at=now()
			WHERE tenant_id=$1 AND source=$2 AND fingerprint=$3`, tenantID, input.Source, input.Fingerprint, input.Status, input.ServiceName,
			input.Environment, input.Severity, input.Title, labels, annotations, rawPayload, incident.ID)
	}
	if err != nil {
		return domain.AlertIngestResult{}, translate(err)
	}

	if changed {
		eventType := "alert.received"
		if input.Status == "RESOLVED" {
			eventType = "alert.resolution_candidate"
		} else if found && !createdIncident {
			eventType = "alert.refired"
		}
		payload, _ := json.Marshal(map[string]any{
			"source": input.Source, "fingerprint": input.Fingerprint, "status": input.Status,
			"title": input.Title, "severity": input.Severity, "labels": input.Labels,
		})
		event, appendErr := appendEventTx(ctx, tx, roomID, eventType, "SYSTEM", nil, nil, payload)
		if appendErr != nil {
			return domain.AlertIngestResult{}, appendErr
		}
		events = append(events, event)
		incident.LastSeq = event.RoomSeq
	}

	alert, err := scanAlert(tx.QueryRow(ctx, `SELECT `+alertColumns+` FROM alerts a WHERE a.tenant_id=$1 AND a.source=$2 AND a.fingerprint=$3`, tenantID, input.Source, input.Fingerprint))
	if err != nil {
		return domain.AlertIngestResult{}, translate(err)
	}
	return domain.AlertIngestResult{Alert: alert, Incident: incident, CreatedIncident: createdIncident, Changed: changed, Events: events}, nil
}
