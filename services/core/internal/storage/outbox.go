package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// OutboxMessage is the transport-neutral envelope handed to a publisher.
// Keeping it independent of Kafka makes the business transaction testable
// without requiring a broker on a developer laptop.
type OutboxMessage struct {
	ID            string          `json:"id"`
	AggregateType string          `json:"aggregate_type"`
	AggregateID   string          `json:"aggregate_id"`
	EventType     string          `json:"event_type"`
	Topic         string          `json:"topic"`
	Key           string          `json:"key"`
	Payload       json.RawMessage `json:"payload"`
	Headers       json.RawMessage `json:"headers"`
	Attempts      int             `json:"attempts"`
}

// ClaimOutbox atomically leases messages. SKIP LOCKED allows multiple relay
// workers to run concurrently without publishing the same pending row.
func (s *Store) ClaimOutbox(ctx context.Context, worker string, limit int, lease time.Duration) ([]OutboxMessage, error) {
	if limit < 1 || limit > 500 {
		limit = 100
	}
	if lease <= 0 {
		lease = 30 * time.Second
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx, `
		WITH candidates AS (
			SELECT id FROM outbox_messages
			WHERE (status='PENDING' AND available_at <= now())
			   OR (status='PROCESSING' AND locked_at < now() - $2::interval)
			ORDER BY created_at, id
			FOR UPDATE SKIP LOCKED LIMIT $1
		)
		UPDATE outbox_messages o SET status='PROCESSING', locked_by=$3, locked_at=now(), attempts=o.attempts+1
		FROM candidates c WHERE o.id=c.id
		RETURNING o.id,o.aggregate_type,o.aggregate_id,o.event_type,o.topic,o.message_key,o.payload,o.headers,o.attempts`,
		limit, lease.String(), worker)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]OutboxMessage, 0)
	for rows.Next() {
		var item OutboxMessage
		if err := rows.Scan(&item.ID, &item.AggregateType, &item.AggregateID, &item.EventType, &item.Topic, &item.Key, &item.Payload, &item.Headers, &item.Attempts); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return items, nil
}

func (s *Store) MarkOutboxPublished(ctx context.Context, worker, id string) error {
	_, err := s.pool.Exec(ctx, `UPDATE outbox_messages SET status='PUBLISHED', published_at=now(), locked_by=NULL, locked_at=NULL WHERE id=$1 AND locked_by=$2`, id, worker)
	return err
}

func (s *Store) MarkOutboxRetry(ctx context.Context, worker, id string, cause error, maxAttempts int) error {
	if maxAttempts < 1 {
		maxAttempts = 8
	}
	status := "PENDING"
	if cause == nil {
		cause = fmt.Errorf("unknown publish error")
	}
	// The retry decision is atomic if two relay instances race after a lease
	// expires. Backoff is capped at 60 seconds so a broker outage cannot create a
	// hot retry loop while recovery still remains prompt for incident events.
	_, err := s.pool.Exec(ctx, `UPDATE outbox_messages SET
		status=CASE WHEN attempts >= $3 THEN 'DEAD' ELSE $4 END,
		available_at=now() + make_interval(secs => LEAST(60, power(2,GREATEST(attempts-1,0))::int)),
		last_error=$5, locked_by=NULL, locked_at=NULL
		WHERE id=$1 AND locked_by=$2`, id, worker, maxAttempts, status, cause.Error())
	return err
}

// TryBeginInbox makes a consumer idempotent. It returns false for a duplicate
// event, so the caller can acknowledge it without repeating side effects.
func (s *Store) TryBeginInbox(ctx context.Context, consumer, eventID string) (bool, error) {
	var inserted bool
	err := s.pool.QueryRow(ctx, `INSERT INTO inbox_messages(consumer_name,event_id) VALUES($1,$2)
		ON CONFLICT DO NOTHING RETURNING true`, consumer, eventID).Scan(&inserted)
	if err == pgx.ErrNoRows {
		return false, nil
	}
	return inserted, err
}
