// events.go 持久化有序 RoomEvent 及其 Transactional Outbox 记录。
package storage

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"
	"github.com/relayops/relayops/services/core/internal/domain"
	"github.com/relayops/relayops/services/core/internal/telemetry"
)

// appendEventTx 递增房间序号、写入 RoomEvent，并在同一事务插入 Outbox。所有业务状态变更都通过它进入房间时间线与 Relay 发布路径。
func appendEventTx(ctx context.Context, tx pgx.Tx, roomID, eventType, actorType string, actorID, clientMessageID *string, payload []byte) (domain.RoomEvent, error) {
	var seq int64
	if err := tx.QueryRow(ctx, `UPDATE rooms SET last_seq=last_seq+1 WHERE id=$1 RETURNING last_seq`, roomID).Scan(&seq); err != nil {
		return domain.RoomEvent{}, translate(err)
	}
	var event domain.RoomEvent
	traceID := telemetry.TraceID(ctx)
	err := tx.QueryRow(ctx, `INSERT INTO room_events(room_id,room_seq,event_type,actor_type,actor_id,client_message_id,payload,trace_id)
		VALUES($1,$2,$3,$4,$5,$6,$7,NULLIF($8,'')) RETURNING id,room_id,room_seq,event_type,actor_type,actor_id,client_message_id,payload,trace_id,created_at`,
		roomID, seq, eventType, actorType, actorID, clientMessageID, payload, traceID).
		Scan(&event.ID, &event.RoomID, &event.RoomSeq, &event.EventType, &event.ActorType, &event.ActorID, &event.ClientMessageID, &event.Payload, &event.TraceID, &event.CreatedAt)
	if err != nil {
		return domain.RoomEvent{}, err
	}
	// 该插入有意与 room_events 放在同一事务中；如果发布前进程退出，Relay 重启后仍可发布。
	_, err = tx.Exec(ctx, `INSERT INTO outbox_messages
		(id,aggregate_type,aggregate_id,event_type,topic,message_key,payload,headers)
		VALUES($1,'room',$2::uuid,$3,'relayops.room-events',$2::text,$4,$5)`,
		event.ID, roomID, eventType, payload, traceHeaders(event.RoomSeq, traceID))
	return event, err
}

// traceHeaders 为 Outbox 生成含 room_seq 与 traceparent 的 headers。Relay 发布房间事件时用它把追踪上下文带到下游。
func traceHeaders(seq int64, traceID string) json.RawMessage {
	value := map[string]any{"room_seq": seq}
	if traceID != "" {
		value["traceparent"] = telemetry.Traceparent(traceID)
	}
	body, _ := json.Marshal(value)
	return body
}

// AppendMessage 由 Commander/Responder 向房间追加聊天消息，并用 client_message_id 去重。协作聊天依赖它写入有序 message.created 事件。
func (s *Store) AppendMessage(ctx context.Context, userID, roomID string, input domain.MessageInput) (domain.RoomEvent, bool, error) {
	if len(input.ClientMessageID) < 8 || len(input.ClientMessageID) > 100 || len(input.Content) < 1 || len(input.Content) > 4000 {
		return domain.RoomEvent{}, false, domain.ErrInvalid
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.RoomEvent{}, false, err
	}
	defer tx.Rollback(ctx)
	var lastSeq int64
	if err = tx.QueryRow(ctx, `SELECT r.last_seq FROM rooms r JOIN incident_participants p ON p.incident_id=r.incident_id
		WHERE r.id=$1 AND p.user_id=$2 AND p.role IN('COMMANDER','RESPONDER') FOR UPDATE OF r`, roomID, userID).Scan(&lastSeq); err != nil {
		return domain.RoomEvent{}, false, translate(err)
	}
	var existing domain.RoomEvent
	err = tx.QueryRow(ctx, `SELECT e.id,e.room_id,e.room_seq,e.event_type,e.actor_type,e.actor_id,u.display_name,
		e.client_message_id,e.payload,e.trace_id,e.created_at FROM room_events e LEFT JOIN users u ON u.id=e.actor_id
		WHERE e.actor_id=$1 AND e.client_message_id=$2`, userID, input.ClientMessageID).
		Scan(&existing.ID, &existing.RoomID, &existing.RoomSeq, &existing.EventType, &existing.ActorType, &existing.ActorID, &existing.ActorName,
			&existing.ClientMessageID, &existing.Payload, &existing.TraceID, &existing.CreatedAt)
	if err == nil {
		return existing, false, nil
	}
	if err != pgx.ErrNoRows {
		return domain.RoomEvent{}, false, err
	}
	payload, _ := json.Marshal(map[string]string{"content": input.Content})
	actor := userID
	clientID := input.ClientMessageID
	event, err := appendEventTx(ctx, tx, roomID, "message.created", "USER", &actor, &clientID, payload)
	if err != nil {
		return domain.RoomEvent{}, false, err
	}
	var name string
	if err = tx.QueryRow(ctx, `SELECT display_name FROM users WHERE id=$1`, userID).Scan(&name); err != nil {
		return domain.RoomEvent{}, false, err
	}
	event.ActorName = &name
	if err = tx.Commit(ctx); err != nil {
		return domain.RoomEvent{}, false, err
	}
	return event, true, nil
}

// ListEvents 按房间序号分页返回成员可见的时间线。前端增量同步房间事件依赖它。
func (s *Store) ListEvents(ctx context.Context, userID, roomID string, after int64, limit int) ([]domain.RoomEvent, error) {
	if limit < 1 || limit > 100 {
		limit = 100
	}
	var allowed bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM room_members WHERE room_id=$1 AND user_id=$2)`, roomID, userID).Scan(&allowed); err != nil {
		return nil, err
	}
	if !allowed {
		return nil, domain.ErrForbidden
	}
	rows, err := s.pool.Query(ctx, `SELECT e.id,e.room_id,e.room_seq,e.event_type,e.actor_type,e.actor_id,u.display_name,
		e.client_message_id,e.payload,e.trace_id,e.created_at FROM room_events e LEFT JOIN users u ON u.id=e.actor_id
		WHERE e.room_id=$1 AND e.room_seq>$2 ORDER BY e.room_seq LIMIT $3`, roomID, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	events := make([]domain.RoomEvent, 0)
	for rows.Next() {
		var e domain.RoomEvent
		if err := rows.Scan(&e.ID, &e.RoomID, &e.RoomSeq, &e.EventType, &e.ActorType, &e.ActorID, &e.ActorName, &e.ClientMessageID, &e.Payload, &e.TraceID, &e.CreatedAt); err != nil {
			return nil, err
		}
		events = append(events, e)
	}
	return events, rows.Err()
}

// CanAccessRoom 判断用户是否为房间成员。WebSocket/SSE 订阅前用它拒绝未授权连接。
func (s *Store) CanAccessRoom(ctx context.Context, userID, roomID string) (bool, error) {
	var allowed bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM room_members WHERE room_id=$1 AND user_id=$2)`, roomID, userID).Scan(&allowed)
	return allowed, err
}
