package realtime

import (
	"testing"
	"time"

	"github.com/relayops/relayops/services/core/internal/domain"
)

func TestHubPublishesAndUnsubscribes(t *testing.T) {
	h := NewHub()
	s := h.Subscribe("room-1")
	h.Publish(domain.RoomEvent{RoomID: "room-1", RoomSeq: 1})
	select {
	case e := <-s.Events:
		if e.RoomSeq != 1 {
			t.Fatalf("got seq %d", e.RoomSeq)
		}
	case <-time.After(time.Second):
		t.Fatal("event not delivered")
	}
	h.Unsubscribe(s)
	if got := h.Count("room-1"); got != 0 {
		t.Fatalf("count=%d", got)
	}
}

func TestSlowSubscriberIsEvicted(t *testing.T) {
	h := NewHub()
	s := h.Subscribe("room-1")
	for i := 0; i < SendQueueSize+1; i++ {
		h.Publish(domain.RoomEvent{RoomID: "room-1", RoomSeq: int64(i + 1)})
	}
	select {
	case <-s.Done:
	case <-time.After(time.Second):
		t.Fatal("slow subscriber not evicted")
	}
}
