// outbox.go 实现基于 Lease 的 Outbox 领取、发布和重试状态。
package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// OutboxMessage 是交给发布器的传输无关消息封装。
// 将它与 Kafka 解耦后，无需在开发机启动 Broker 也能测试业务事务。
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

// ApplyRoomEventProjection 在 Inbox 去重和读模型写入之间使用同一事务，
// 只有事务成功后 Consumer 才应提交 Kafka Offset。
func (s *Store) ApplyRoomEventProjection(ctx context.Context, consumer string, item OutboxMessage) (bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	var inserted bool
	err = tx.QueryRow(ctx, `INSERT INTO inbox_messages(consumer_name,event_id) VALUES($1,$2) ON CONFLICT DO NOTHING RETURNING true`, consumer, item.ID).Scan(&inserted)
	if err == pgx.ErrNoRows {
		return false, tx.Commit(ctx)
	}
	if err != nil {
		return false, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO room_event_projections(consumer_name,event_id,room_id,room_seq,event_type,payload,headers) VALUES($1,$2,$3,COALESCE(NULLIF(($4::jsonb->>'room_seq'),'')::bigint,0),$5,$6,$4)`, consumer, item.ID, item.AggregateID, item.Headers, item.EventType, item.Payload)
	if err != nil {
		return false, err
	}
	if err = tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// ClaimOutbox 原子领取消息并写入 Lease。SKIP LOCKED 允许多个 Relay Worker 并行，
// 避免同时发布同一条待处理记录。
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

// MarkOutboxPublished 在当前 Worker 仍持有租约时把消息标为 PUBLISHED。Relay 成功投递 Kafka 后用它避免重复发布。
func (s *Store) MarkOutboxPublished(ctx context.Context, worker, id string) error {
	_, err := s.pool.Exec(ctx, `UPDATE outbox_messages SET status='PUBLISHED', published_at=now(), locked_by=NULL, locked_at=NULL WHERE id=$1 AND locked_by=$2`, id, worker)
	return err
}

// MarkOutboxRetry 在持有租约时按指数退避重试或标 DEAD。Relay 发布失败后用它保证房间事件最终可恢复，同时限制重试风暴。
func (s *Store) MarkOutboxRetry(ctx context.Context, worker, id string, cause error, maxAttempts int) error {
	if maxAttempts < 1 {
		maxAttempts = 8
	}
	status := "PENDING"
	if cause == nil {
		cause = fmt.Errorf("unknown publish error")
	}
	// 两个 Relay 实例在 Lease 过期后竞争时，重试决策仍是原子的。
	// Backoff 上限为 60 秒，避免 Broker 故障造成高频重试，同时保证 Incident 事件能及时恢复。
	_, err := s.pool.Exec(ctx, `UPDATE outbox_messages SET
		status=CASE WHEN attempts >= $3 THEN 'DEAD' ELSE $4 END,
		available_at=now() + make_interval(secs => LEAST(60, power(2,GREATEST(attempts-1,0))::int)),
		last_error=$5, locked_by=NULL, locked_at=NULL
		WHERE id=$1 AND locked_by=$2`, id, worker, maxAttempts, status, cause.Error())
	return err
}

// TryBeginInbox 让消费者具备幂等性；遇到重复事件时返回 false，调用方可以确认消息而不重复副作用。
func (s *Store) TryBeginInbox(ctx context.Context, consumer, eventID string) (bool, error) {
	var inserted bool
	err := s.pool.QueryRow(ctx, `INSERT INTO inbox_messages(consumer_name,event_id) VALUES($1,$2)
		ON CONFLICT DO NOTHING RETURNING true`, consumer, eventID).Scan(&inserted)
	if err == pgx.ErrNoRows {
		return false, nil
	}
	return inserted, err
}
