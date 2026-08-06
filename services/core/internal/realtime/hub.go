package realtime

import (
	"sync"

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
	mu    sync.RWMutex
	rooms map[string]map[string]*Subscription
}

func NewHub() *Hub { return &Hub{rooms: make(map[string]map[string]*Subscription)} }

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
