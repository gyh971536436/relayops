// consumer.go 实现 Raw→Normalized→Incident 两段告警消费流水线。
package alertconsumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/relayops/relayops/services/core/internal/domain"
	"github.com/relayops/relayops/services/core/internal/storage"
	"github.com/segmentio/kafka-go"
)

const maxRetryCount = 3

type Repository interface {
	NormalizeAlertEvent(context.Context, string, storage.OutboxMessage, domain.AlertEnvelopeV1, string) (bool, error)
	ProjectNormalizedAlert(context.Context, string, string, storage.OutboxMessage, domain.AlertEnvelopeV1, domain.CorrelationPolicy) (domain.AlertCorrelationResult, bool, error)
	FlushReadyAlertGroups(context.Context, string, domain.CorrelationPolicy, int) ([]domain.RoomEvent, error)
	MarkAlertEventFailed(context.Context, string, error) error
}

type EventPublisher interface{ Publish(domain.RoomEvent) }

type Options struct {
	Brokers              []string
	RawTopic             string
	NormalizedTopic      string
	RawRetryTopic        string
	NormalizedRetryTopic string
	DLQTopic             string
	NormalizerGroup      string
	ProjectorGroup       string
	CommanderID          string
	CorrelationPolicy    domain.CorrelationPolicy
	FlushInterval        time.Duration
}

type Stats struct {
	Received, Processed, Duplicates, Retried, Dead atomic.Uint64
}

// Snapshot 导出当前计数快照，供心跳与运维观察流水线吞吐。
func (s *Stats) Snapshot() map[string]any {
	return map[string]any{"received": s.Received.Load(), "processed": s.Processed.Load(),
		"duplicates": s.Duplicates.Load(), "retried": s.Retried.Load(), "dead": s.Dead.Load()}
}

type pipeline struct {
	stage       string
	mainReader  *kafka.Reader
	retryReader *kafka.Reader
	retryWriter *kafka.Writer
	group       string
}

type Consumer struct {
	repo       Repository
	publisher  EventPublisher
	options    Options
	logger     *slog.Logger
	deadWriter *kafka.Writer
	pipelines  []*pipeline
	stats      Stats
}

// New 组装 Raw 标准化与 Normalized 投影两条流水线的 Reader/Writer。
func New(repo Repository, publisher EventPublisher, options Options, logger *slog.Logger) *Consumer {
	if options.RawTopic == "" {
		options.RawTopic = "alerts.raw.v1"
	}
	if options.NormalizedTopic == "" {
		options.NormalizedTopic = "alerts.normalized.v1"
	}
	if options.RawRetryTopic == "" {
		options.RawRetryTopic = options.RawTopic + ".retry"
	}
	if options.NormalizedRetryTopic == "" {
		options.NormalizedRetryTopic = options.NormalizedTopic + ".retry"
	}
	if options.DLQTopic == "" {
		options.DLQTopic = "alerts.dlq.v1"
	}
	if options.NormalizerGroup == "" {
		options.NormalizerGroup = "relayops-alert-normalizer-v1"
	}
	if options.ProjectorGroup == "" {
		options.ProjectorGroup = "relayops-alert-projector-v1"
	}
	if options.FlushInterval <= 0 {
		options.FlushInterval = time.Second
	}
	// reader 按 Topic/Group 创建手动提交的 Kafka Reader。
	reader := func(topic, group string) *kafka.Reader {
		return kafka.NewReader(kafka.ReaderConfig{Brokers: options.Brokers, Topic: topic, GroupID: group, MinBytes: 1, MaxBytes: 10e6, CommitInterval: 0})
	}
	// writer 创建全副本确认的 Kafka Writer。
	writer := func(topic string) *kafka.Writer {
		return kafka.NewWriter(kafka.WriterConfig{Brokers: options.Brokers, Topic: topic, Balancer: &kafka.Hash{}, RequiredAcks: int(kafka.RequireAll)})
	}
	return &Consumer{repo: repo, publisher: publisher, options: options, logger: logger,
		deadWriter: writer(options.DLQTopic),
		pipelines: []*pipeline{
			{stage: "raw", mainReader: reader(options.RawTopic, options.NormalizerGroup), retryReader: reader(options.RawRetryTopic, options.NormalizerGroup+"-retry"), retryWriter: writer(options.RawRetryTopic), group: options.NormalizerGroup},
			{stage: "normalized", mainReader: reader(options.NormalizedTopic, options.ProjectorGroup), retryReader: reader(options.NormalizedRetryTopic, options.ProjectorGroup+"-retry"), retryWriter: writer(options.NormalizedRetryTopic), group: options.ProjectorGroup},
		},
	}
}

// Stats 返回消费统计快照，供心跳上报。
func (c *Consumer) Stats() map[string]any { return c.stats.Snapshot() }

// Close 关闭两条流水线的 Kafka 客户端，进程退出时释放连接。
func (c *Consumer) Close() error {
	var result error
	for _, item := range c.pipelines {
		for _, closer := range []interface{ Close() error }{item.mainReader, item.retryReader, item.retryWriter} {
			if err := closer.Close(); err != nil {
				result = errors.Join(result, err)
			}
		}
	}
	if err := c.deadWriter.Close(); err != nil {
		result = errors.Join(result, err)
	}
	return result
}

// Run 并行消费各流水线的主/重试 Topic，并启动到期分组刷新循环。
func (c *Consumer) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	errs := make(chan error, len(c.pipelines)*2)
	for _, item := range c.pipelines {
		for _, reader := range []*kafka.Reader{item.mainReader, item.retryReader} {
			wg.Add(1)
			go func(flow *pipeline, source *kafka.Reader) {
				defer wg.Done()
				if err := c.consume(ctx, flow, source); err != nil && ctx.Err() == nil {
					errs <- err
				}
			}(item, reader)
		}
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	go c.flushLoop(ctx)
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

// flushLoop 周期性刷出已到期的告警分组并发布房间事件，推进 group_wait 后的 Incident 投影。
func (c *Consumer) flushLoop(ctx context.Context) {
	ticker := time.NewTicker(c.options.FlushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			events, err := c.repo.FlushReadyAlertGroups(ctx, c.options.CommanderID, c.options.CorrelationPolicy, 20)
			if err != nil {
				if ctx.Err() == nil && c.logger != nil {
					c.logger.Warn("flush alert groups failed", "error", err)
				}
				continue
			}
			if c.publisher != nil {
				for _, event := range events {
					c.publisher.Publish(event)
				}
			}
		}
	}
}

// consume 循环拉取消息并交给 handle。
func (c *Consumer) consume(ctx context.Context, flow *pipeline, reader *kafka.Reader) error {
	for {
		message, err := reader.FetchMessage(ctx)
		if err != nil {
			return err
		}
		if err = c.handle(ctx, flow, reader, message); err != nil {
			return err
		}
	}
}

// handle 等待重试窗口后处理消息；成功提交 Offset，失败转发 Retry/DLQ。
func (c *Consumer) handle(ctx context.Context, flow *pipeline, reader *kafka.Reader, message kafka.Message) error {
	c.stats.Received.Add(1)
	if wait := retryWait(message.Headers, time.Now()); wait > 0 {
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	var item storage.OutboxMessage
	if err := json.Unmarshal(message.Value, &item); err != nil || item.ID == "" || item.AggregateID == "" {
		return c.forwardAndCommit(ctx, flow, reader, message, fmt.Errorf("malformed outbox envelope"), true)
	}
	processed, err := c.process(ctx, flow.stage, item)
	if err == nil {
		if err = reader.CommitMessages(ctx, message); err != nil {
			return err
		}
		if processed {
			c.stats.Processed.Add(1)
		} else {
			c.stats.Duplicates.Add(1)
		}
		return nil
	}
	permanent := errors.Is(err, domain.ErrInvalid) || errors.Is(err, domain.ErrConflict) || errors.Is(err, domain.ErrNotFound)
	if permanent || retryCount(message.Headers) >= maxRetryCount {
		_ = c.repo.MarkAlertEventFailed(ctx, item.AggregateID, err)
		return c.forwardAndCommit(ctx, flow, reader, message, err, true)
	}
	return c.forwardAndCommit(ctx, flow, reader, message, err, false)
}

// process 按 stage 把信封交给标准化或 Incident 投影，并发布产生的房间事件。
func (c *Consumer) process(ctx context.Context, stage string, item storage.OutboxMessage) (bool, error) {
	var envelope domain.AlertEnvelopeV1
	if err := json.Unmarshal(item.Payload, &envelope); err != nil {
		return false, domain.ErrInvalid
	}
	if item.AggregateID != envelope.EventID || item.AggregateType != "alert_event" {
		return false, domain.ErrInvalid
	}
	switch stage {
	case "raw":
		if item.EventType != "alert.raw.received" {
			return false, domain.ErrInvalid
		}
		return c.repo.NormalizeAlertEvent(ctx, c.options.NormalizerGroup, item, envelope, c.options.NormalizedTopic)
	case "normalized":
		if item.EventType != "alert.normalized" {
			return false, domain.ErrInvalid
		}
		result, processed, err := c.repo.ProjectNormalizedAlert(ctx, c.options.ProjectorGroup, c.options.CommanderID, item, envelope, c.options.CorrelationPolicy)
		if err != nil || !processed {
			return processed, err
		}
		if c.publisher != nil {
			for _, event := range result.Events {
				c.publisher.Publish(event)
			}
		}
		return true, nil
	default:
		return false, domain.ErrInvalid
	}
}

// forwardAndCommit 把失败消息写入 Retry/DLQ（含退避截止时间）后再提交 Offset。
func (c *Consumer) forwardAndCommit(ctx context.Context, flow *pipeline, reader *kafka.Reader, message kafka.Message, cause error, dead bool) error {
	headers := append([]kafka.Header(nil), message.Headers...)
	headers = append(headers, kafka.Header{Key: "x-consumer-error", Value: []byte(cause.Error())}, kafka.Header{Key: "x-alert-stage", Value: []byte(flow.stage)})
	writer := flow.retryWriter
	if dead {
		writer = c.deadWriter
		c.stats.Dead.Add(1)
	} else {
		count := retryCount(message.Headers) + 1
		delay := time.Second * time.Duration(1<<min(count-1, 3))
		headers = append(headers,
			kafka.Header{Key: "x-retry-count", Value: []byte(strconv.Itoa(count))},
			kafka.Header{Key: "x-not-before-unix-ms", Value: []byte(strconv.FormatInt(time.Now().Add(delay).UnixMilli(), 10))})
		c.stats.Retried.Add(1)
	}
	if err := writer.WriteMessages(ctx, kafka.Message{Key: message.Key, Value: message.Value, Headers: headers}); err != nil {
		return err
	}
	return reader.CommitMessages(ctx, message)
}

// retryCount 取消息头中最大重试次数，决定继续重试还是进入 DLQ。
func retryCount(headers []kafka.Header) int {
	value := 0
	for _, header := range headers {
		if header.Key == "x-retry-count" {
			parsed, _ := strconv.Atoi(string(header.Value))
			if parsed > value {
				value = parsed
			}
		}
	}
	return value
}

// retryWait 根据 x-not-before 头计算还需等待的退避时间，避免立即打爆下游。
func retryWait(headers []kafka.Header, now time.Time) time.Duration {
	var notBefore int64
	for _, header := range headers {
		if header.Key == "x-not-before-unix-ms" {
			parsed, _ := strconv.ParseInt(string(header.Value), 10, 64)
			if parsed > notBefore {
				notBefore = parsed
			}
		}
	}
	if notBefore == 0 {
		return 0
	}
	wait := time.UnixMilli(notBefore).Sub(now)
	if wait < 0 {
		return 0
	}
	return wait
}
