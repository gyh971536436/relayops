// kafka.go 将 Outbox 消息适配到 Kafka/Redpanda Producer 客户端。
package messaging

import (
	"context"
	"encoding/json"

	"github.com/relayops/relayops/services/core/internal/storage"
	"github.com/segmentio/kafka-go"
)

// KafkaPublisher 是生产适配器。Relay 和领域层只依赖 Publisher 接口，
// 因此本地测试可以使用 Fake，不必启动 Redpanda。
type KafkaPublisher struct{ writer *kafka.Writer }

// NewKafkaPublisher 创建同步、全副本确认的 Kafka Writer，作为 Outbox 的生产适配器。
func NewKafkaPublisher(brokers []string) *KafkaPublisher {
	return &KafkaPublisher{writer: &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
		Async:        false,
	}}
}

// Publish 把 Outbox 消息序列化后写入目标 Topic，完成事务后的最终投递。
func (p *KafkaPublisher) Publish(ctx context.Context, item storage.OutboxMessage) error {
	body, err := json.Marshal(item)
	if err != nil {
		return err
	}
	return p.writer.WriteMessages(ctx, kafka.Message{Topic: item.Topic, Key: []byte(item.Key), Value: body})
}

// Close 关闭底层 Writer，进程退出时释放 Kafka 连接。
func (p *KafkaPublisher) Close() error { return p.writer.Close() }
