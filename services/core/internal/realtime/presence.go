// presence.go 使用 Redis 保存短时、可重建的在线连接状态。
package realtime

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

type PresenceRecord struct {
	UserID, ConnectionID, GatewayID string
	Epoch                           int64
}

type Presence struct {
	client *redis.Client
	ttl    time.Duration
}

func NewPresence(client *redis.Client, ttl time.Duration) *Presence {
	return &Presence{client: client, ttl: ttl}
}

func (p *Presence) key(userID, connectionID string) string {
	return fmt.Sprintf("presence:%s:%s", userID, connectionID)
}

func (p *Presence) Put(ctx context.Context, record PresenceRecord) error {
	body, _ := json.Marshal(record)
	return p.client.Set(ctx, p.key(record.UserID, record.ConnectionID), body, p.ttl).Err()
}
func (p *Presence) Renew(ctx context.Context, userID, connectionID string) error {
	return p.client.Expire(ctx, p.key(userID, connectionID), p.ttl).Err()
}
func (p *Presence) Remove(ctx context.Context, userID, connectionID string) error {
	return p.client.Del(ctx, p.key(userID, connectionID)).Err()
}
