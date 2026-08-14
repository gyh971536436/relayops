// alert_stream.go 实现 AlertEvent 接收、Normalizer 投影和最终 Incident 投影的事务边界。
package storage

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/relayops/relayops/services/core/internal/domain"
	"github.com/relayops/relayops/services/core/internal/telemetry"
)

// AcceptAlertEvent 将不可变事件和 Raw Outbox 放在同一事务中。
func (s *Store) AcceptAlertEvent(ctx context.Context, raw domain.AlertEnvelopeV1, rawTopic string) (domain.AlertReceipt, error) {
	input := domain.NormalizeAlertEnvelope(raw)
	if domain.ValidateAlertEnvelope(input) != nil || rawTopic == "" {
		return domain.AlertReceipt{}, domain.ErrInvalid
	}
	payload, err := json.Marshal(input)
	if err != nil || len(payload) > domain.MaxAlertPayloadBytes {
		return domain.AlertReceipt{}, domain.ErrInvalid
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.AlertReceipt{}, err
	}
	defer tx.Rollback(ctx)
	var eventID string
	err = tx.QueryRow(ctx, `INSERT INTO alert_events(
		id,idempotency_key,tenant_id,source,source_event_id,service_name,environment,region,
		alert_class,severity,status,event_time,received_at,schema_version,payload_json)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)
		ON CONFLICT(tenant_id,source,source_event_id) DO NOTHING RETURNING id`,
		input.EventID, input.IdempotencyKey, input.TenantID, input.Source, input.SourceEventID,
		input.Service, input.Environment, input.Region, input.AlertClass, input.Severity, input.Status,
		input.StartsAt, input.ReceivedAt, input.SchemaVersion, payload).Scan(&eventID)
	created := err == nil
	if err == pgx.ErrNoRows {
		err = tx.QueryRow(ctx, `SELECT id FROM alert_events WHERE tenant_id=$1 AND source=$2 AND source_event_id=$3`,
			input.TenantID, input.Source, input.SourceEventID).Scan(&eventID)
	}
	if err != nil {
		return domain.AlertReceipt{}, translate(err)
	}
	if created {
		headers, _ := json.Marshal(map[string]any{"schema_version": input.SchemaVersion, "trace_id": input.TraceID, "stage": "raw"})
		_, err = tx.Exec(ctx, `INSERT INTO outbox_messages(id,aggregate_type,aggregate_id,event_type,topic,message_key,payload,headers)
			VALUES($1,'alert_event',$2,'alert.raw.received',$3,$4,$5,$6)`,
			uuid.NewString(), eventID, rawTopic, input.TenantID+":"+input.Source, payload, headers)
		if err != nil {
			return domain.AlertReceipt{}, err
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return domain.AlertReceipt{}, err
	}
	return domain.AlertReceipt{EventID: eventID, Status: "RECEIVED", Created: created}, nil
}

// NormalizeAlertEvent 以 Inbox 去重，在同一事务中推进状态并生成 normalized Outbox。
func (s *Store) NormalizeAlertEvent(ctx context.Context, consumer string, item OutboxMessage, input domain.AlertEnvelopeV1, normalizedTopic string) (bool, error) {
	input = domain.NormalizeAlertEnvelope(input)
	if consumer == "" || normalizedTopic == "" || domain.ValidateAlertEnvelope(input) != nil || item.ID == "" {
		return false, domain.ErrInvalid
	}
	payload, err := json.Marshal(input)
	if err != nil {
		return false, domain.ErrInvalid
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	inserted, err := beginInboxTx(ctx, tx, consumer, item.ID)
	if err != nil || !inserted {
		if err != nil {
			return false, err
		}
		return false, tx.Commit(ctx)
	}
	var currentStatus string
	if err = tx.QueryRow(ctx, `SELECT processing_status FROM alert_events WHERE id=$1 FOR UPDATE`, input.EventID).Scan(&currentStatus); err != nil {
		return false, translate(err)
	}
	if currentStatus == "NORMALIZED" || currentStatus == "PROJECTED" {
		return false, tx.Commit(ctx)
	}
	if currentStatus != "RECEIVED" {
		return false, fmt.Errorf("alert event %s cannot normalize from %s", input.EventID, currentStatus)
	}
	if _, err = tx.Exec(ctx, `UPDATE alert_events SET processing_status='NORMALIZED',normalized_at=now(),last_error=NULL WHERE id=$1`, input.EventID); err != nil {
		return false, err
	}
	headers, _ := json.Marshal(map[string]any{"schema_version": input.SchemaVersion, "trace_id": input.TraceID, "stage": "normalized"})
	_, err = tx.Exec(ctx, `INSERT INTO outbox_messages(id,aggregate_type,aggregate_id,event_type,topic,message_key,payload,headers)
		VALUES($1,'alert_event',$2,'alert.normalized',$3,$4,$5,$6)`,
		uuid.NewString(), input.EventID, normalizedTopic,
		input.TenantID+":"+input.Service+":"+input.AlertClass, payload, headers)
	if err != nil {
		return false, err
	}
	if err = tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// ProjectNormalizedAlert 在一个事务中完成 Inbox、旧 Alert/Incident 兼容投影和事件状态推进。
func (s *Store) ProjectNormalizedAlert(ctx context.Context, consumer, commanderID string, item OutboxMessage, envelope domain.AlertEnvelopeV1) (domain.AlertIngestResult, bool, error) {
	envelope = domain.NormalizeAlertEnvelope(envelope)
	if consumer == "" || commanderID == "" || item.ID == "" || domain.ValidateAlertEnvelope(envelope) != nil {
		return domain.AlertIngestResult{}, false, domain.ErrInvalid
	}
	ctx = telemetry.Context(ctx, envelope.TraceID)
	input := domain.NormalizeAlertInput(envelope.ToAlertInput())
	if domain.ValidateAlertInput(input) != nil {
		return domain.AlertIngestResult{}, false, domain.ErrInvalid
	}
	labels, err := json.Marshal(input.Labels)
	if err != nil {
		return domain.AlertIngestResult{}, false, domain.ErrInvalid
	}
	annotations, err := json.Marshal(input.Annotations)
	if err != nil {
		return domain.AlertIngestResult{}, false, domain.ErrInvalid
	}
	rawPayload, err := json.Marshal(input)
	if err != nil || len(rawPayload) > domain.MaxAlertPayloadBytes {
		return domain.AlertIngestResult{}, false, domain.ErrInvalid
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.AlertIngestResult{}, false, err
	}
	defer tx.Rollback(ctx)
	inserted, err := beginInboxTx(ctx, tx, consumer, item.ID)
	if err != nil || !inserted {
		if err != nil {
			return domain.AlertIngestResult{}, false, err
		}
		return domain.AlertIngestResult{}, false, tx.Commit(ctx)
	}
	var currentStatus string
	if err = tx.QueryRow(ctx, `SELECT processing_status FROM alert_events WHERE id=$1 FOR UPDATE`, envelope.EventID).Scan(&currentStatus); err != nil {
		return domain.AlertIngestResult{}, false, translate(err)
	}
	if currentStatus == "PROJECTED" {
		return domain.AlertIngestResult{}, false, tx.Commit(ctx)
	}
	if currentStatus != "NORMALIZED" {
		return domain.AlertIngestResult{}, false, fmt.Errorf("alert event %s cannot project from %s", envelope.EventID, currentStatus)
	}
	result, err := ingestAlertTx(ctx, tx, commanderID, input, labels, annotations, rawPayload)
	if err != nil {
		return domain.AlertIngestResult{}, false, err
	}
	_, err = tx.Exec(ctx, `UPDATE alert_events SET processing_status='PROJECTED',projected_at=now(),last_error=NULL WHERE id=$1`, envelope.EventID)
	if err != nil {
		return domain.AlertIngestResult{}, false, err
	}
	if err = tx.Commit(ctx); err != nil {
		return domain.AlertIngestResult{}, false, err
	}
	return result, true, nil
}

func beginInboxTx(ctx context.Context, tx pgx.Tx, consumer, eventID string) (bool, error) {
	var inserted bool
	err := tx.QueryRow(ctx, `INSERT INTO inbox_messages(consumer_name,event_id) VALUES($1,$2)
		ON CONFLICT DO NOTHING RETURNING true`, consumer, eventID).Scan(&inserted)
	if err == pgx.ErrNoRows {
		return false, nil
	}
	return inserted, err
}

func (s *Store) MarkAlertEventFailed(ctx context.Context, eventID string, cause error) error {
	if eventID == "" || cause == nil {
		return nil
	}
	_, err := s.pool.Exec(ctx, `UPDATE alert_events SET processing_status='FAILED',last_error=$2
		WHERE id=$1 AND processing_status IN('RECEIVED','NORMALIZED')`, eventID, cause.Error())
	return err
}
