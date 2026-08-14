// worker.go 负责持久化执行任务的领取、执行、完成、重试和对账。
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

type Options struct {
	WorkerID          string
	PollInterval      time.Duration
	Lease             time.Duration
	BatchSize         int
	HeartbeatInterval time.Duration
}

// Run 使用适合本地演示的默认参数启动执行循环。
func Run(ctx context.Context, store *storage.Store, client *executorclient.Client, publisher Publisher, logger *slog.Logger) {
	RunWithOptions(ctx, store, client, publisher, logger, Options{WorkerID: "core-execution-worker", PollInterval: time.Second, Lease: 30 * time.Second, BatchSize: 20, HeartbeatInterval: 10 * time.Second})
}

// RunWithOptions 启动一个 Worker。心跳与任务轮询独立，避免慢外部调用造成假死判断。
func RunWithOptions(ctx context.Context, store *storage.Store, client *executorclient.Client, publisher Publisher, logger *slog.Logger, options Options) {
	if options.WorkerID == "" {
		options.WorkerID = "execution-worker"
	}
	if options.PollInterval < 100*time.Millisecond {
		options.PollInterval = 500 * time.Millisecond
	}
	if options.Lease < 15*time.Second {
		options.Lease = 30 * time.Second
	}
	if options.BatchSize < 1 || options.BatchSize > 100 {
		options.BatchSize = 20
	}
	if options.HeartbeatInterval < time.Second {
		options.HeartbeatInterval = 10 * time.Second
	}
	// heartbeat 写入 execution-worker 心跳，与任务轮询解耦以免慢调用造成假死。
	heartbeat := func() {
		heartbeatCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := store.UpsertHeartbeat(heartbeatCtx, "execution-worker", options.WorkerID, "RUNNING", map[string]any{"poll_interval": options.PollInterval.String(), "lease": options.Lease.String()}); err != nil {
			logger.Warn("execution worker heartbeat failed", "error", err)
		}
	}
	heartbeat()
	heartbeatCtx, heartbeatCancel := context.WithCancel(ctx)
	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		ticker := time.NewTicker(options.HeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-heartbeatCtx.Done():
				return
			case <-ticker.C:
				heartbeat()
			}
		}
	}()
	defer func() {
		heartbeatCancel()
		<-heartbeatDone
	}()
	ticker := time.NewTicker(options.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = store.UpsertHeartbeat(shutdownCtx, "execution-worker", options.WorkerID, "STOPPING", nil)
			cancel()
			return
		case <-ticker.C:
			expiredEvents, reapErr := store.ReapExpiredExecutionTasks(ctx, options.BatchSize)
			if reapErr != nil {
				logger.Error("reap expired execution tasks", "error", reapErr)
			}
			for _, event := range expiredEvents {
				publisher.Publish(event)
			}
			task, err := store.ClaimExecutionTask(ctx, options.WorkerID, options.Lease)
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
				event, completeErr := store.CompleteExecutionTask(ctx, options.WorkerID, task.ID, outcome)
				if completeErr != nil {
					logger.Error("complete execution task", "error", completeErr)
				} else if event != nil {
					publisher.Publish(*event)
				}
			} else if !errors.Is(err, domain.ErrNotFound) {
				logger.Error("claim execution task", "error", err)
			}
			unknown, listErr := store.ListUnknownExecutions(ctx, options.BatchSize)
			if listErr != nil {
				logger.Error("list unknown executions", "error", listErr)
				continue
			}
			for _, item := range unknown {
				result, found, lookupErr := client.Lookup(ctx, item.Request.IdempotencyKey)
				if lookupErr != nil {
					logger.Warn("reconcile execution", "task_id", item.ID, "error", lookupErr)
					if deferErr := store.DeferUnknownExecution(ctx, item.ID, 5*time.Second, lookupErr); deferErr != nil {
						logger.Error("defer reconciliation", "task_id", item.ID, "error", deferErr)
					}
					continue
				}
				var event *domain.RoomEvent
				var resolveErr error
				if found {
					event, resolveErr = store.ResolveUnknownExecution(ctx, item.ID, result, true)
				} else {
					event, resolveErr = store.RequeueUnknownExecution(ctx, item.ID)
				}
				if resolveErr != nil && !errors.Is(resolveErr, domain.ErrConflict) {
					logger.Error("resolve unknown execution", "task_id", item.ID, "error", resolveErr)
				}
				if resolveErr == nil && event != nil {
					publisher.Publish(*event)
				}
			}
		}
	}
}
