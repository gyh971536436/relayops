// execution-worker 将持久化副作用 Worker 作为独立进程运行，避免慢执行或失败阻塞 Core 请求。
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
	"github.com/relayops/relayops/services/core/internal/config"
	"github.com/relayops/relayops/services/core/internal/executionworker"
	"github.com/relayops/relayops/services/core/internal/executorclient"
	"github.com/relayops/relayops/services/core/internal/realtime"
	"github.com/relayops/relayops/services/core/internal/storage"
)

// main 启动独立执行 Worker：领取持久化副作用任务并调用 Executor，避免阻塞 Core HTTP。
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
	redisClient := redis.NewClient(&redis.Options{
		Addr: cfg.RedisAddr, Password: cfg.RedisPassword, PoolSize: cfg.RedisPoolSize, MinIdleConns: cfg.RedisMinIdleConns,
		PoolTimeout: cfg.RedisPoolTimeout, DialTimeout: cfg.RedisDialTimeout, ReadTimeout: cfg.RedisReadTimeout, WriteTimeout: cfg.RedisWriteTimeout,
	})
	defer redisClient.Close()
	if err = redisClient.Ping(startup).Err(); err != nil {
		logger.Error("connect redis", "error", err)
		os.Exit(1)
	}
	hub := realtime.NewHub()
	instanceID := cfg.InstanceID + "-execution-" + uuid.NewString()[:8]
	hub.SetBroadcaster(realtime.NewRedisBroadcaster(redisClient, hub, cfg.RealtimeChannel, instanceID, logger))
	client := executorclient.New(cfg.ExecutorBaseURL, cfg.ExecutorToken)
	runCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	logger.Info("execution worker started", "worker_id", instanceID)
	executionworker.RunWithOptions(runCtx, store, client, hub, logger, executionworker.Options{WorkerID: instanceID, PollInterval: cfg.ExecutionPoll, Lease: cfg.ExecutionLease, BatchSize: 20})
}

// healthcheck 检查是否存在新鲜的 execution-worker 心跳。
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
	if err := store.CheckServiceHeartbeat(ctx, "execution-worker", cfg.HeartbeatStaleAfter); err != nil {
		os.Exit(1)
	}
}
