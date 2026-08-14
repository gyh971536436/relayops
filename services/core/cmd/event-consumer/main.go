// event-consumer 启动 Redpanda Consumer Group，把 RoomEvent 投影到 PostgreSQL 读模型。
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/relayops/relayops/services/core/internal/config"
	"github.com/relayops/relayops/services/core/internal/eventconsumer"
	"github.com/relayops/relayops/services/core/internal/storage"
)

// main 启动房间事件消费进程：把 Kafka 中的 RoomEvent 投影到 PostgreSQL 读模型。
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
	startup, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	store, err := storage.OpenWithPoolConfig(startup, cfg.DatabaseURL, storage.PoolConfig{MaxConns: 10, MinConns: 1, ConnectTimeout: cfg.DBConnectTimeout, MaxConnLifetime: cfg.DBMaxConnLifetime, MaxConnIdleTime: cfg.DBMaxConnIdleTime, HealthCheckPeriod: cfg.DBHealthCheck})
	if err != nil {
		logger.Error("open database", "error", err)
		os.Exit(1)
	}
	defer store.Close()
	migrations := os.Getenv("MIGRATIONS_DIR")
	if migrations == "" {
		migrations = "migrations"
	}
	if err = store.Migrate(startup, migrations); err != nil {
		logger.Error("migrate database", "error", err)
		os.Exit(1)
	}
	instance := cfg.InstanceID + "-event-consumer"
	consumer := eventconsumer.New(store, eventconsumer.Options{Brokers: cfg.KafkaBrokers, Topic: cfg.KafkaTopic, RetryTopic: cfg.KafkaRetryTopic, DLQTopic: cfg.KafkaDLQTopic, GroupID: cfg.KafkaGroupID, ConsumerName: cfg.KafkaGroupID}, logger)
	defer consumer.Close()
	runCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err = store.UpsertHeartbeat(startup, "event-consumer", instance, "RUNNING", map[string]any{"topic": cfg.KafkaTopic}); err != nil {
		logger.Warn("initial consumer heartbeat failed", "error", err)
	}
	go eventconsumer.Heartbeat(runCtx, store, "event-consumer", instance, 10*time.Second, logger)
	logger.Info("event consumer started", "instance_id", instance, "group_id", cfg.KafkaGroupID)
	if err = consumer.Run(runCtx); err != nil {
		logger.Error("event consumer stopped", "error", err)
		os.Exit(1)
	}
}

// healthcheck 检查 event-consumer 心跳是否新鲜，供容器探针判断投影循环是否存活。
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
	if err := store.CheckServiceHeartbeat(ctx, "event-consumer", cfg.HeartbeatStaleAfter); err != nil {
		os.Exit(1)
	}
}
