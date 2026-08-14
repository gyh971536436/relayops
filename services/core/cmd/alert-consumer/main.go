// alert-consumer 运行 Raw Normalizer 和 Normalized Incident Projector 两个 Consumer Group。
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/relayops/relayops/services/core/internal/alertconsumer"
	"github.com/relayops/relayops/services/core/internal/config"
	"github.com/relayops/relayops/services/core/internal/domain"
	"github.com/relayops/relayops/services/core/internal/realtime"
	"github.com/relayops/relayops/services/core/internal/storage"
)

// main 启动告警消费进程：并行运行 Raw 标准化与 Normalized 投影两个 Consumer Group。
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
	store, err := storage.OpenWithPoolConfig(startup, cfg.DatabaseURL, storage.PoolConfig{
		MaxConns: int32(cfg.DBMaxConns), MinConns: int32(cfg.DBMinConns), ConnectTimeout: cfg.DBConnectTimeout,
		MaxConnLifetime: cfg.DBMaxConnLifetime, MaxConnIdleTime: cfg.DBMaxConnIdleTime, HealthCheckPeriod: cfg.DBHealthCheck,
	})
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
	commander, err := store.FindUserByEmail(startup, cfg.DemoUserEmail)
	if err != nil {
		logger.Error("find alert commander", "error", err)
		os.Exit(1)
	}
	redisClient := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr, Password: cfg.RedisPassword, PoolSize: cfg.RedisPoolSize,
		MinIdleConns: cfg.RedisMinIdleConns, PoolTimeout: cfg.RedisPoolTimeout, DialTimeout: cfg.RedisDialTimeout,
		ReadTimeout: cfg.RedisReadTimeout, WriteTimeout: cfg.RedisWriteTimeout})
	defer redisClient.Close()
	if err = redisClient.Ping(startup).Err(); err != nil {
		logger.Error("connect redis", "error", err)
		os.Exit(1)
	}
	instance := cfg.InstanceID + "-alert-consumer-" + uuid.NewString()[:8]
	hub := realtime.NewHub()
	hub.SetBroadcaster(realtime.NewRedisBroadcaster(redisClient, hub, cfg.RealtimeChannel, instance, logger))
	consumer := alertconsumer.New(store, hub, alertconsumer.Options{
		Brokers: cfg.KafkaBrokers, RawTopic: cfg.AlertRawTopic, NormalizedTopic: cfg.AlertNormalizedTopic,
		RawRetryTopic: cfg.AlertRawRetryTopic, NormalizedRetryTopic: cfg.AlertNormalizedRetryTopic,
		DLQTopic: cfg.AlertDLQTopic, NormalizerGroup: cfg.AlertNormalizerGroup,
		ProjectorGroup: cfg.AlertProjectorGroup, CommanderID: commander.ID,
		CorrelationPolicy: domain.CorrelationPolicy{StrategyVersion: cfg.AlertGroupStrategy, SelectedLabels: cfg.AlertGroupLabels,
			GroupWait: cfg.AlertGroupWait, GroupInterval: cfg.AlertGroupInterval, RepeatInterval: cfg.AlertRepeatInterval,
			TopologyWindow: cfg.AlertTopologyWindow},
	}, logger)
	defer consumer.Close()
	runCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err = store.UpsertHeartbeat(startup, "alert-consumer", instance, "RUNNING", consumer.Stats()); err != nil {
		logger.Warn("initial heartbeat failed", "error", err)
	}
	go heartbeat(runCtx, store, consumer, instance, logger)
	logger.Info("alert consumer started", "instance_id", instance, "raw_topic", cfg.AlertRawTopic, "normalized_topic", cfg.AlertNormalizedTopic)
	if err = consumer.Run(runCtx); err != nil {
		logger.Error("alert consumer stopped", "error", err)
		os.Exit(1)
	}
}

// heartbeat 周期性写入 alert-consumer 心跳与统计，供探针和运维判断流水线是否在推进。
func heartbeat(ctx context.Context, store *storage.Store, consumer *alertconsumer.Consumer, instance string, logger *slog.Logger) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			heartbeatCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			if err := store.UpsertHeartbeat(heartbeatCtx, "alert-consumer", instance, "RUNNING", consumer.Stats()); err != nil {
				logger.Warn("alert consumer heartbeat failed", "error", err)
			}
			cancel()
		}
	}
}

// healthcheck 检查 alert-consumer 心跳是否新鲜，供容器探针判断消费循环是否存活。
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
	if err := store.CheckServiceHeartbeat(ctx, "alert-consumer", cfg.HeartbeatStaleAfter); err != nil {
		os.Exit(1)
	}
}
