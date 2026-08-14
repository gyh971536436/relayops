// hub.go 实现房间事件的进程内扇出层：网络写入不放在 Hub 锁内，并限制每个订阅者的积压。
package realtime

import (
	"context"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/relayops/relayops/services/core/internal/domain"
)

// SendQueueSize 是每条连接的背压上限；队列满说明客户端过慢，会断开它以保护其他连接。
const SendQueueSize = 128

type Subscription struct {
	ID     string
	RoomID string
	Events chan domain.RoomEvent
	Done   chan struct{}
	once   sync.Once
}

// Close 通知 WebSocket 写协程退出；sync.Once 保证多个清理路径并发执行时不会重复 close。
func (s *Subscription) Close() { s.once.Do(func() { close(s.Done) }) }

type Hub struct {
	mu          sync.RWMutex
	rooms       map[string]map[string]*Subscription
	broadcaster Broadcaster
}

type Broadcaster interface {
	Publish(context.Context, domain.RoomEvent) error
}

// NewHub 创建空的房间到订阅者注册表。
func NewHub() *Hub { return &Hub{rooms: make(map[string]map[string]*Subscription)} }

// SetBroadcaster 设置本地扇出之后使用的跨实例发布器。
func (h *Hub) SetBroadcaster(value Broadcaster) {
	h.mu.Lock()
	h.broadcaster = value
	h.mu.Unlock()
}

// Subscribe 为房间注册一个有界队列，并返回连接生命周期句柄。
func (h *Hub) Subscribe(roomID string) *Subscription {
	s := &Subscription{ID: uuid.NewString(), RoomID: roomID, Events: make(chan domain.RoomEvent, SendQueueSize), Done: make(chan struct{})}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.rooms[roomID] == nil {
		h.rooms[roomID] = make(map[string]*Subscription)
	}
	h.rooms[roomID][s.ID] = s
	return s
}

// Unsubscribe 移除订阅者并关闭 Done 信号。
func (h *Hub) Unsubscribe(s *Subscription) {
	h.mu.Lock()
	if room := h.rooms[s.RoomID]; room != nil {
		delete(room, s.ID)
		if len(room) == 0 {
			delete(h.rooms, s.RoomID)
		}
	}
	h.mu.Unlock()
	s.Close()
}

// Publish 先本地投递，再尽力广播给其他实例。
func (h *Hub) Publish(event domain.RoomEvent) {
	h.publishLocal(event)
	h.mu.RLock()
	broadcaster := h.broadcaster
	h.mu.RUnlock()
	if broadcaster != nil {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_ = broadcaster.Publish(ctx, event)
		cancel()
	}
}

// PublishRemote 投递其他实例收到的事件，但不再次广播，避免形成回环。
func (h *Hub) PublishRemote(event domain.RoomEvent) { h.publishLocal(event) }

// publishLocal 向本房间订阅者非阻塞投递；队列满则踢掉慢客户端以保护其他连接。
func (h *Hub) publishLocal(event domain.RoomEvent) {
	h.mu.RLock()
	room := h.rooms[event.RoomID]
	subs := make([]*Subscription, 0, len(room))
	for _, s := range room {
		subs = append(subs, s)
	}
	h.mu.RUnlock()
	for _, s := range subs {
		select {
		case s.Events <- event:
		case <-s.Done:
		default:
			h.Unsubscribe(s)
		}
	}
}

// Count 返回房间当前订阅数，便于观测扇出规模。
func (h *Hub) Count(roomID string) int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.rooms[roomID])
}
