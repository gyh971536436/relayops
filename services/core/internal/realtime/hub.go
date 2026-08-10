package realtime

import (
	"context"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/relayops/relayops/services/core/internal/domain"
)

const SendQueueSize = 128

type Subscription struct {
	ID     string
	RoomID string
	Events chan domain.RoomEvent
	Done   chan struct{}
	once   sync.Once
}

func (s *Subscription) Close() { s.once.Do(func() { close(s.Done) }) }

type Hub struct {
	mu          sync.RWMutex
	rooms       map[string]map[string]*Subscription
	broadcaster Broadcaster
}

type Broadcaster interface {
	Publish(context.Context, domain.RoomEvent) error
}

func NewHub() *Hub { return &Hub{rooms: make(map[string]map[string]*Subscription)} }

func (h *Hub) SetBroadcaster(value Broadcaster) {
	h.mu.Lock()
	h.broadcaster = value
	h.mu.Unlock()
}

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

// PublishRemote delivers an event received from another gateway without
// publishing it back to Redis and creating an event loop.
func (h *Hub) PublishRemote(event domain.RoomEvent) { h.publishLocal(event) }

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

func (h *Hub) Count(roomID string) int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.rooms[roomID])
}
