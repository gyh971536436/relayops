// redis_broadcaster.go 通过 Redis Pub/Sub 在多个 Core 实例间转发 Hub 事件。
package realtime

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/relayops/relayops/services/core/internal/domain"
)

type redisEnvelope struct {
	Origin string           `json:"origin"`
	Event  domain.RoomEvent `json:"event"`
}

// RedisBroadcaster 提供低延迟跨实例路径。PostgreSQL 仍是事实来源，
// room_seq 补放可以修复 Pub/Sub 消息丢失。
type RedisBroadcaster struct {
	client          *redis.Client
	hub             *Hub
	channel, origin string
	logger          *slog.Logger
}

// NewRedisBroadcaster 创建跨实例 Pub/Sub 桥接器。
func NewRedisBroadcaster(client *redis.Client, hub *Hub, channel, origin string, logger *slog.Logger) *RedisBroadcaster {
	return &RedisBroadcaster{client: client, hub: hub, channel: channel, origin: origin, logger: logger}
}

// Publish 把房间事件发布到 Redis Channel，供其他 Core 实例本地扇出。
func (b *RedisBroadcaster) Publish(ctx context.Context, event domain.RoomEvent) error {
	body, err := json.Marshal(redisEnvelope{Origin: b.origin, Event: event})
	if err != nil {
		return err
	}
	return b.client.Publish(ctx, b.channel, body).Err()
}

// Run 持续订阅 Channel，中断后指数退避重连。
func (b *RedisBroadcaster) Run(ctx context.Context) {
	backoff := 100 * time.Millisecond
	for ctx.Err() == nil {
		err := b.consume(ctx)
		if ctx.Err() != nil {
			return
		}
		b.logger.Warn("realtime redis subscription interrupted; retrying", "error", err, "backoff", backoff)
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		backoff *= 2
		if backoff > 5*time.Second {
			backoff = 5 * time.Second
		}
	}
}

// consume 接收远程事件并 PublishRemote，跳过本实例自己发出的消息以免回环。
func (b *RedisBroadcaster) consume(ctx context.Context) error {
	subscription := b.client.Subscribe(ctx, b.channel)
	defer subscription.Close()
	if _, err := subscription.Receive(ctx); err != nil {
		return err
	}
	for {
		message, err := subscription.ReceiveMessage(ctx)
		if err != nil {
			return err
		}
		var envelope redisEnvelope
		if json.Unmarshal([]byte(message.Payload), &envelope) != nil || envelope.Origin == b.origin || envelope.Event.ID == "" {
			continue
		}
		b.hub.PublishRemote(envelope.Event)
	}
}
