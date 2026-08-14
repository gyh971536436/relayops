package alertconsumer

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/relayops/relayops/services/core/internal/domain"
	"github.com/relayops/relayops/services/core/internal/storage"
	"github.com/segmentio/kafka-go"
)

type fakeRepository struct{ normalized, projected int }

func (f *fakeRepository) NormalizeAlertEvent(context.Context, string, storage.OutboxMessage, domain.AlertEnvelopeV1, string) (bool, error) {
	f.normalized++
	return true, nil
}
func (f *fakeRepository) ProjectNormalizedAlert(context.Context, string, string, storage.OutboxMessage, domain.AlertEnvelopeV1, domain.CorrelationPolicy) (domain.AlertCorrelationResult, bool, error) {
	f.projected++
	return domain.AlertCorrelationResult{}, true, nil
}
func (f *fakeRepository) FlushReadyAlertGroups(context.Context, string, domain.CorrelationPolicy, int) ([]domain.RoomEvent, error) {
	return nil, nil
}
func (f *fakeRepository) MarkAlertEventFailed(context.Context, string, error) error { return nil }

func validEnvelope() domain.AlertEnvelopeV1 {
	now := time.Now().UTC()
	return domain.AlertEnvelopeV1{EventID: uuid.NewString(), IdempotencyKey: "12345678", TenantID: "default", Source: "demo",
		SourceEventID: "event-1", Service: "order", Environment: "staging", Region: "local", AlertClass: "high-5xx",
		Severity: "SEV1", Status: "FIRING", StartsAt: now, ReceivedAt: now, Labels: map[string]any{}, Annotations: map[string]any{},
		SchemaVersion: "alert-envelope/v1", TraceID: "0123456789abcdef0123456789abcdef"}
}

func TestProcessRoutesStages(t *testing.T) {
	repo := &fakeRepository{}
	consumer := &Consumer{repo: repo, options: Options{NormalizerGroup: "normalizer", ProjectorGroup: "projector", NormalizedTopic: "normalized", CommanderID: "commander"}}
	payload, _ := json.Marshal(validEnvelope())
	var envelope domain.AlertEnvelopeV1
	_ = json.Unmarshal(payload, &envelope)
	item := storage.OutboxMessage{ID: uuid.NewString(), AggregateType: "alert_event", AggregateID: envelope.EventID, EventType: "alert.raw.received", Payload: payload}
	if processed, err := consumer.process(context.Background(), "raw", item); err != nil || !processed {
		t.Fatalf("raw processed=%v err=%v", processed, err)
	}
	item.EventType = "alert.normalized"
	if processed, err := consumer.process(context.Background(), "normalized", item); err != nil || !processed {
		t.Fatalf("normalized processed=%v err=%v", processed, err)
	}
	if repo.normalized != 1 || repo.projected != 1 {
		t.Fatalf("unexpected calls: %#v", repo)
	}
}

func TestProcessRejectsMalformedPayloadAndStage(t *testing.T) {
	consumer := &Consumer{repo: &fakeRepository{}}
	if _, err := consumer.process(context.Background(), "raw", storage.OutboxMessage{Payload: []byte("bad")}); err != domain.ErrInvalid {
		t.Fatalf("malformed err=%v", err)
	}
	envelope := validEnvelope()
	payload, _ := json.Marshal(envelope)
	item := storage.OutboxMessage{AggregateType: "alert_event", AggregateID: envelope.EventID, Payload: payload}
	if _, err := consumer.process(context.Background(), "unknown", item); err != domain.ErrInvalid {
		t.Fatalf("stage err=%v", err)
	}
	item.AggregateID = uuid.NewString()
	if _, err := consumer.process(context.Background(), "raw", item); err != domain.ErrInvalid {
		t.Fatalf("mismatched aggregate accepted: %v", err)
	}
}

func TestRetryCount(t *testing.T) {
	if retryCount(nil) != 0 || retryCount([]kafka.Header{{Key: "x-retry-count", Value: []byte("1")}, {Key: "x-retry-count", Value: []byte("2")}}) != 2 {
		t.Fatal("unexpected retry count")
	}
}

func TestRetryWaitUsesLatestDeadline(t *testing.T) {
	now := time.Unix(100, 0)
	headers := []kafka.Header{{Key: "x-not-before-unix-ms", Value: []byte("100500")}, {Key: "x-not-before-unix-ms", Value: []byte("101000")}}
	if got := retryWait(headers, now); got != time.Second {
		t.Fatalf("wait=%s", got)
	}
}
