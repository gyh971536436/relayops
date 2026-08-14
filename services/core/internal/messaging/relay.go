// relay.go 实现 Transactional Outbox 的轮询发布侧。
package messaging

import (
	"context"
	"time"

	"github.com/relayops/relayops/services/core/internal/storage"
)

type OutboxRepository interface {
	ClaimOutbox(context.Context, string, int, time.Duration) ([]storage.OutboxMessage, error)
	MarkOutboxPublished(context.Context, string, string) error
	MarkOutboxRetry(context.Context, string, string, error, int) error
}

type Publisher interface {
	Publish(context.Context, storage.OutboxMessage) error
}

type Relay struct {
	Repo        OutboxRepository
	Publisher   Publisher
	Worker      string
	BatchSize   int
	Lease       time.Duration
	MaxAttempts int
}

// RunOnce 领取一批 Outbox 并尝试发布：失败记重试，成功标记已发布。短小确定性便于测试，长驻进程用 Ticker 周期调用。
func (r Relay) RunOnce(ctx context.Context) (published, retried int, err error) {
	items, err := r.Repo.ClaimOutbox(ctx, r.Worker, r.BatchSize, r.Lease)
	if err != nil {
		return 0, 0, err
	}
	for _, item := range items {
		if err := r.Publisher.Publish(ctx, item); err != nil {
			retried++
			if markErr := r.Repo.MarkOutboxRetry(ctx, r.Worker, item.ID, err, r.MaxAttempts); markErr != nil {
				return published, retried, markErr
			}
			continue
		}
		if err := r.Repo.MarkOutboxPublished(ctx, r.Worker, item.ID); err != nil {
			return published, retried, err
		}
		published++
	}
	return published, retried, nil
}
