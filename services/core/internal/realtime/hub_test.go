package realtime

import (
	"context"
	"testing"
	"time"

	"github.com/relayops/relayops/services/core/internal/domain"
)

type recordingBroadcaster struct{ events []domain.RoomEvent }

func (b *recordingBroadcaster) Publish(_ context.Context, event domain.RoomEvent) error {
	b.events = append(b.events, event)
	return nil
}

type bridgeBroadcaster struct{ remote *Hub }

func (b bridgeBroadcaster) Publish(_ context.Context, event domain.RoomEvent) error {
	b.remote.PublishRemote(event)
	return nil
}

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

func TestRemoteEventDoesNotLoopBackToBroadcaster(t *testing.T) {
	h := NewHub()
	remote := &recordingBroadcaster{}
	h.SetBroadcaster(remote)
	s := h.Subscribe("room-1")
	h.PublishRemote(domain.RoomEvent{ID: "e-1", RoomID: "room-1", RoomSeq: 1})
	if len(remote.events) != 0 {
		t.Fatal("remote event was republished")
	}
	select {
	case event := <-s.Events:
		if event.ID != "e-1" {
			t.Fatal("wrong event")
		}
	default:
		t.Fatal("remote event not delivered")
	}
}

func TestTwoHubInstancesReceiveSameEvent(t *testing.T) {
	first, second := NewHub(), NewHub()
	first.SetBroadcaster(bridgeBroadcaster{remote: second})
	local, remote := first.Subscribe("room-1"), second.Subscribe("room-1")
	event := domain.RoomEvent{ID: "event-1", RoomID: "room-1", RoomSeq: 7}
	first.Publish(event)
	for name, subscription := range map[string]*Subscription{"local": local, "remote": remote} {
		select {
		case got := <-subscription.Events:
			if got.ID != event.ID || got.RoomSeq != event.RoomSeq {
				t.Fatalf("%s 收到错误事件: %+v", name, got)
			}
		case <-time.After(time.Second):
			t.Fatalf("%s 未收到跨实例事件", name)
		}
	}
}
