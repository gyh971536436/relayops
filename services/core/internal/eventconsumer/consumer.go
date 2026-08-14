// consumer.go 实现 Kafka/Redpanda Consumer：手动提交 Offset、Inbox 去重、读模型投影和失败转发。
package eventconsumer

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/relayops/relayops/services/core/internal/storage"
	"github.com/segmentio/kafka-go"
)

const maxRetryCount = 3

type Options struct {
	Brokers      []string
	Topic        string
	RetryTopic   string
	DLQTopic     string
	GroupID      string
	ConsumerName string
}

type Consumer struct {
	mainReader  *kafka.Reader
	retryReader *kafka.Reader
	deadWriter  *kafka.Writer
	retryWriter *kafka.Writer
	store       *storage.Store
	options     Options
	logger      *slog.Logger
}

// New 组装主 Topic 与 Retry Topic 的 Reader 以及 Retry/DLQ Writer，准备房间事件投影消费。
func New(store *storage.Store, options Options, logger *slog.Logger) *Consumer {
	if options.Topic == "" {
		options.Topic = "relayops.room-events"
	}
	if options.RetryTopic == "" {
		options.RetryTopic = options.Topic + ".retry"
	}
	if options.DLQTopic == "" {
		options.DLQTopic = options.Topic + ".dlq"
	}
	if options.GroupID == "" {
		options.GroupID = "relayops-room-projection"
	}
	if options.ConsumerName == "" {
		options.ConsumerName = options.GroupID
	}
	return &Consumer{
		mainReader:  kafka.NewReader(kafka.ReaderConfig{Brokers: options.Brokers, Topic: options.Topic, GroupID: options.GroupID, MinBytes: 1, MaxBytes: 10e6, CommitInterval: 0}),
		retryReader: kafka.NewReader(kafka.ReaderConfig{Brokers: options.Brokers, Topic: options.RetryTopic, GroupID: options.GroupID, MinBytes: 1, MaxBytes: 10e6, CommitInterval: 0}),
		deadWriter:  kafka.NewWriter(kafka.WriterConfig{Brokers: options.Brokers, Topic: options.DLQTopic, Balancer: &kafka.Hash{}, RequiredAcks: int(kafka.RequireAll)}),
		retryWriter: kafka.NewWriter(kafka.WriterConfig{Brokers: options.Brokers, Topic: options.RetryTopic, Balancer: &kafka.Hash{}, RequiredAcks: int(kafka.RequireAll)}),
		store:       store, options: options, logger: logger,
	}
}

// Close 关闭全部 Kafka 客户端，进程退出时释放连接。
func (c *Consumer) Close() error {
	var errs []error
	for _, closer := range []interface{ Close() error }{c.mainReader, c.retryReader, c.deadWriter, c.retryWriter} {
		if err := closer.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("close consumer: %v", errs)
	}
	return nil
}

// Run 并行消费主 Topic 与 Retry Topic，任一失败则取消其余循环。
func (c *Consumer) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for _, reader := range []*kafka.Reader{c.mainReader, c.retryReader} {
		wg.Add(1)
		go func(reader *kafka.Reader) {
			defer wg.Done()
			if err := c.consume(ctx, reader); err != nil && ctx.Err() == nil {
				errs <- err
			}
		}(reader)
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-ctx.Done():
		return nil
	case err := <-errs:
		cancel()
		return err
	case <-done:
		return nil
	}
}

// consume 循环拉取消息并交给 handle；处理失败立即返回，避免提交后续 Offset。
func (c *Consumer) consume(ctx context.Context, reader *kafka.Reader) error {
	for {
		message, err := reader.FetchMessage(ctx)
		if err != nil {
			return err
		}
		if err = c.handle(ctx, reader, message); err != nil {
			c.logger.Error("consume event failed", "topic", message.Topic, "partition", message.Partition, "offset", message.Offset, "error", err)
			// 处理或转发失败时不能继续提交后续 Offset，否则 Kafka 可能把当前失败消息一并确认。
			return err
		}
	}
}

// handle 解析 Outbox、投影读模型；成功则提交 Offset，失败则转发 Retry 或 DLQ。
func (c *Consumer) handle(ctx context.Context, reader *kafka.Reader, message kafka.Message) error {
	var item storage.OutboxMessage
	if err := json.Unmarshal(message.Value, &item); err != nil || item.ID == "" || item.AggregateID == "" {
		return c.forwardAndCommit(ctx, reader, message, c.options.DLQTopic, "malformed event", true)
	}
	processed, err := c.store.ApplyRoomEventProjection(ctx, c.options.ConsumerName, item)
	if err == nil {
		if err = reader.CommitMessages(ctx, message); err != nil {
			return err
		}
		c.logger.Info("event consumed", "event_id", item.ID, "room_id", item.AggregateID, "duplicate", !processed)
		return nil
	}
	retries := retryCount(message.Headers)
	if retries >= maxRetryCount {
		return c.forwardAndCommit(ctx, reader, message, c.options.DLQTopic, err.Error(), true)
	}
	return c.forwardAndCommit(ctx, reader, message, c.options.RetryTopic, err.Error(), false)
}

// forwardAndCommit 把失败消息写入 Retry/DLQ 后再提交 Offset，保证不丢且不卡死分区。
func (c *Consumer) forwardAndCommit(ctx context.Context, reader *kafka.Reader, message kafka.Message, topic, reason string, dead bool) error {
	headers := append([]kafka.Header(nil), message.Headers...)
	headers = append(headers, kafka.Header{Key: "x-consumer-error", Value: []byte(reason)})
	if !dead {
		count := retryCount(message.Headers) + 1
		headers = append(headers, kafka.Header{Key: "x-retry-count", Value: []byte(strconv.Itoa(count))})
	}
	writer := c.retryWriter
	if dead {
		writer = c.deadWriter
	}
	if err := writer.WriteMessages(ctx, kafka.Message{Topic: topic, Key: message.Key, Value: message.Value, Headers: headers}); err != nil {
		return err
	}
	return reader.CommitMessages(ctx, message)
}

// retryCount 读取消息头中的重试次数，决定继续重试还是进入 DLQ。
func retryCount(headers []kafka.Header) int {
	for _, header := range headers {
		if header.Key == "x-retry-count" {
			count, _ := strconv.Atoi(string(header.Value))
			return count
		}
	}
	return 0
}

// Heartbeat 周期性写入消费心跳，供探针判断投影循环是否存活。
func Heartbeat(ctx context.Context, store *storage.Store, service, instance string, interval time.Duration, logger *slog.Logger) {
	if interval < time.Second {
		interval = 10 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			heartbeatCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			if err := store.UpsertHeartbeat(heartbeatCtx, service, instance, "RUNNING", map[string]any{"topic": "relayops.room-events"}); err != nil {
				logger.Warn("consumer heartbeat failed", "error", err)
			}
			cancel()
		}
	}
}
