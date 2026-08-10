package executionworker

import (
	"context"
	"errors"
	"github.com/relayops/relayops/services/core/internal/domain"
	"github.com/relayops/relayops/services/core/internal/executorclient"
	"github.com/relayops/relayops/services/core/internal/storage"
	"log/slog"
	"time"
)

type Publisher interface{ Publish(domain.RoomEvent) }

func Run(ctx context.Context, store *storage.Store, client *executorclient.Client, publisher Publisher, logger *slog.Logger) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	worker := "core-execution-worker"
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			expiredEvents, reapErr := store.ReapExpiredExecutionTasks(ctx, 20)
			if reapErr != nil {
				logger.Error("reap expired execution tasks", "error", reapErr)
			}
			for _, event := range expiredEvents {
				publisher.Publish(event)
			}
			task, err := store.ClaimExecutionTask(ctx, worker, 30*time.Second)
			if err == nil {
				result, executeErr := client.Execute(ctx, task.Request)
				outcome := domain.ExecutionOutcome{Result: result}
				if executeErr != nil {
					var unknown *executorclient.UnknownOutcomeError
					var retryable *executorclient.RetryableError
					if errors.As(executeErr, &unknown) {
						outcome.Unknown = true
					} else if errors.As(executeErr, &retryable) {
						outcome.Retryable = true
					}
					outcome.Error = executeErr.Error()
				}
				event, completeErr := store.CompleteExecutionTask(ctx, worker, task.ID, outcome)
				if completeErr != nil {
					logger.Error("complete execution task", "error", completeErr)
				} else if event != nil {
					publisher.Publish(*event)
				}
			} else if !errors.Is(err, domain.ErrNotFound) {
				logger.Error("claim execution task", "error", err)
			}
			unknown, _ := store.ListUnknownExecutions(ctx, 10)
			for _, item := range unknown {
				result, found, lookupErr := client.Lookup(ctx, item.Request.IdempotencyKey)
				if lookupErr == nil {
					event, resolveErr := store.ResolveUnknownExecution(ctx, item.ID, result, found)
					if resolveErr == nil && event != nil {
						publisher.Publish(*event)
					}
				}
			}
		}
	}
}
