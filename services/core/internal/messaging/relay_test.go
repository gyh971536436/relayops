package messaging

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/relayops/relayops/services/core/internal/storage"
)

type fakeRepo struct {
	items              []storage.OutboxMessage
	published, retried []string
}

func (f *fakeRepo) ClaimOutbox(context.Context, string, int, time.Duration) ([]storage.OutboxMessage, error) {
	return f.items, nil
}
func (f *fakeRepo) MarkOutboxPublished(_ context.Context, _, id string) error {
	f.published = append(f.published, id)
	return nil
}
func (f *fakeRepo) MarkOutboxRetry(_ context.Context, _, id string, _ error, _ int) error {
	f.retried = append(f.retried, id)
	return nil
}

type fakePublisher struct{ fail bool }

func (p fakePublisher) Publish(context.Context, storage.OutboxMessage) error {
	if p.fail {
		return errors.New("broker unavailable")
	}
	return nil
}

func TestRelayPublishesAndMarks(t *testing.T) {
	r := &fakeRepo{items: []storage.OutboxMessage{{ID: "a"}, {ID: "b"}}}
	p, n, err := (Relay{Repo: r, Publisher: fakePublisher{}, Worker: "test", BatchSize: 10}).RunOnce(context.Background())
	if err != nil || p != 2 || n != 0 || len(r.published) != 2 {
		t.Fatalf("published=%d retried=%d err=%v marks=%v", p, n, err, r.published)
	}
}

func TestRelayRetriesPublisherFailure(t *testing.T) {
	r := &fakeRepo{items: []storage.OutboxMessage{{ID: "a"}}}
	p, n, err := (Relay{Repo: r, Publisher: fakePublisher{fail: true}, Worker: "test"}).RunOnce(context.Background())
	if err != nil || p != 0 || n != 1 || len(r.retried) != 1 {
		t.Fatalf("published=%d retried=%d err=%v marks=%v", p, n, err, r.retried)
	}
}
