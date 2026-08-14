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

// NewPresence 创建基于 Redis 的在线状态存储，TTL 到期即视为离线。
func NewPresence(client *redis.Client, ttl time.Duration) *Presence {
	return &Presence{client: client, ttl: ttl}
}

// key 生成 Presence 键，按用户与连接隔离。
func (p *Presence) key(userID, connectionID string) string {
	return fmt.Sprintf("presence:%s:%s", userID, connectionID)
}

// Put 写入连接在线记录，供多实例查询谁在房间。
func (p *Presence) Put(ctx context.Context, record PresenceRecord) error {
	body, _ := json.Marshal(record)
	return p.client.Set(ctx, p.key(record.UserID, record.ConnectionID), body, p.ttl).Err()
}

// Renew 续期 Presence TTL，由 WebSocket Pong 驱动。
func (p *Presence) Renew(ctx context.Context, userID, connectionID string) error {
	return p.client.Expire(ctx, p.key(userID, connectionID), p.ttl).Err()
}

// Remove 删除连接记录，断开时立即标记离线。
func (p *Presence) Remove(ctx context.Context, userID, connectionID string) error {
	return p.client.Del(ctx, p.key(userID, connectionID)).Err()
}
