package messaging

import (
	"context"
	"encoding/json"

	"github.com/relayops/relayops/services/core/internal/storage"
	"github.com/segmentio/kafka-go"
)

// KafkaPublisher is the production adapter. The relay and the domain layer
// only depend on Publisher, so local tests can use a fake without Redpanda.
type KafkaPublisher struct{ writer *kafka.Writer }

func NewKafkaPublisher(brokers []string) *KafkaPublisher {
	return &KafkaPublisher{writer: &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
		Async:        false,
	}}
}

func (p *KafkaPublisher) Publish(ctx context.Context, item storage.OutboxMessage) error {
	body, err := json.Marshal(item)
	if err != nil {
		return err
	}
	return p.writer.WriteMessages(ctx, kafka.Message{Topic: item.Topic, Key: []byte(item.Key), Value: body})
}

func (p *KafkaPublisher) Close() error { return p.writer.Close() }
