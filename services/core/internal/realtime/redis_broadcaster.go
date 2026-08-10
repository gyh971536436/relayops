package realtime

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/redis/go-redis/v9"
	"github.com/relayops/relayops/services/core/internal/domain"
)

type redisEnvelope struct {
	Origin string           `json:"origin"`
	Event  domain.RoomEvent `json:"event"`
}

// RedisBroadcaster provides the low-latency cross-instance path. PostgreSQL
// remains the source of truth and room_seq replay repairs Pub/Sub message loss.
type RedisBroadcaster struct {
	client          *redis.Client
	hub             *Hub
	channel, origin string
	logger          *slog.Logger
}

func NewRedisBroadcaster(client *redis.Client, hub *Hub, channel, origin string, logger *slog.Logger) *RedisBroadcaster {
	return &RedisBroadcaster{client: client, hub: hub, channel: channel, origin: origin, logger: logger}
}

func (b *RedisBroadcaster) Publish(ctx context.Context, event domain.RoomEvent) error {
	body, err := json.Marshal(redisEnvelope{Origin: b.origin, Event: event})
	if err != nil {
		return err
	}
	return b.client.Publish(ctx, b.channel, body).Err()
}

func (b *RedisBroadcaster) Run(ctx context.Context) {
	subscription := b.client.Subscribe(ctx, b.channel)
	defer subscription.Close()
	if _, err := subscription.Receive(ctx); err != nil {
		if ctx.Err() == nil {
			b.logger.Error("subscribe realtime redis channel", "error", err)
		}
		return
	}
	for {
		message, err := subscription.ReceiveMessage(ctx)
		if err != nil {
			if ctx.Err() == nil {
				b.logger.Error("receive realtime redis event", "error", err)
			}
			return
		}
		var envelope redisEnvelope
		if json.Unmarshal([]byte(message.Payload), &envelope) != nil || envelope.Origin == b.origin || envelope.Event.ID == "" {
			continue
		}
		b.hub.PublishRemote(envelope.Event)
	}
}
