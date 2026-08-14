// relay 启动 Transactional Outbox 发布器，把已提交房间事件按 Lease/重试语义转发到 Kafka/Redpanda。
package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/relayops/relayops/services/core/internal/config"
	"github.com/relayops/relayops/services/core/internal/messaging"
	"github.com/relayops/relayops/services/core/internal/storage"
)

// main 启动 Outbox Relay：周期领取已提交消息并发布到 Kafka，保证事务提交后最终投递。
func main() {
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		healthcheck()
		return
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	cfg, err := config.Load()
	if err != nil {
		logger.Error("configuration error", "error", err)
		os.Exit(1)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	store, err := storage.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		logger.Error("open database", "error", err)
		os.Exit(1)
	}
	defer store.Close()
	migrations := os.Getenv("MIGRATIONS_DIR")
	if migrations == "" {
		migrations = "migrations"
	}
	if err = store.Migrate(ctx, migrations); err != nil {
		logger.Error("migrate database", "error", err)
		os.Exit(1)
	}
	publisher := messaging.NewKafkaPublisher(cfg.KafkaBrokers)
	defer publisher.Close()
	relay := messaging.Relay{Repo: store, Publisher: publisher, Worker: "relay-" + os.Getenv("HOSTNAME"), BatchSize: 100, Lease: 30 * time.Second, MaxAttempts: 8}
	if relay.Worker == "relay-" {
		relay.Worker = "relay-local"
	}
	runCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-runCtx.Done():
			return
		case <-ticker.C:
			heartbeatCtx, heartbeatCancel := context.WithTimeout(runCtx, 3*time.Second)
			if heartbeatErr := store.UpsertHeartbeat(heartbeatCtx, "outbox-relay", relay.Worker, "RUNNING", map[string]any{"batch_size": relay.BatchSize}); heartbeatErr != nil {
				logger.Warn("outbox relay heartbeat failed", "error", heartbeatErr)
			}
			heartbeatCancel()
			published, retried, runErr := relay.RunOnce(runCtx)
			if runErr != nil && !errors.Is(runErr, context.Canceled) {
				logger.Error("outbox relay failed", "error", runErr)
				continue
			}
			if published > 0 || retried > 0 {
				logger.Info("outbox batch", "published", published, "retried", retried)
			}
		}
	}
}

// healthcheck 检查 Relay 循环是否最近上报过工作进度。
func healthcheck() {
	cfg, err := config.Load()
	if err != nil {
		os.Exit(1)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	store, err := storage.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		os.Exit(1)
	}
	defer store.Close()
	if err := store.CheckServiceHeartbeat(ctx, "outbox-relay", 30*time.Second); err != nil {
		os.Exit(1)
	}
}
