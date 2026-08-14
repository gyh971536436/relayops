// server 启动事务型 Core API、WebSocket Hub、PostgreSQL 存储、Redis Presence 桥接及优雅退出流程。
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/relayops/relayops/services/core/internal/auth"
	"github.com/relayops/relayops/services/core/internal/config"
	"github.com/relayops/relayops/services/core/internal/httpapi"
	"github.com/relayops/relayops/services/core/internal/realtime"
	"github.com/relayops/relayops/services/core/internal/storage"
)

type redisHealthChecker struct{ client *redis.Client }

// Ping 探测 Redis 是否可达，供 HTTP readiness 把实时依赖纳入就绪判断。
func (r redisHealthChecker) Ping(ctx context.Context) error { return r.client.Ping(ctx).Err() }

// main 组装 Core API 进程：加载配置、打开存储、启动实时桥接与升级扫描，并在信号到达时优雅退出。
func main() {
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		healthcheck()
		return
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)
	cfg, err := config.Load()
	if err != nil {
		logger.Error("configuration error", "error", err)
		os.Exit(1)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	store, err := storage.OpenWithPoolConfig(ctx, cfg.DatabaseURL, storage.PoolConfig{
		MaxConns: int32(cfg.DBMaxConns), MinConns: int32(cfg.DBMinConns), ConnectTimeout: cfg.DBConnectTimeout,
		MaxConnLifetime: cfg.DBMaxConnLifetime, MaxConnIdleTime: cfg.DBMaxConnIdleTime, HealthCheckPeriod: cfg.DBHealthCheck,
	})
	if err != nil {
		logger.Error("open database", "error", err)
		os.Exit(1)
	}
	defer store.Close()
	store.ConfigureAgentScheduler(storage.AgentSchedulerPolicy{
		GlobalActive: cfg.AgentGlobalActive, TenantActive: cfg.AgentTenantActive,
		GlobalQueue: cfg.AgentGlobalQueue, TenantQueue: cfg.AgentTenantQueue,
		AgingInterval: cfg.AgentPriorityAging,
	})
	migrations := os.Getenv("MIGRATIONS_DIR")
	if migrations == "" {
		migrations = "migrations"
	}
	if err = store.Migrate(ctx, migrations); err != nil {
		logger.Error("migrate database", "error", err)
		os.Exit(1)
	}
	if err = store.EnsureDemoUser(ctx, cfg.DemoUserEmail, cfg.DemoUserPassword); err != nil {
		logger.Error("seed demo user", "error", err)
		os.Exit(1)
	}
	if err = store.EnsureDemoCollaboration(ctx, cfg.DemoUserEmail); err != nil {
		logger.Error("seed demo collaboration", "error", err)
		os.Exit(1)
	}
	demoUser, err := store.FindUserByEmail(ctx, cfg.DemoUserEmail)
	if err == nil {
		_ = store.EnsureDemoIncident(ctx, demoUser.ID)
	}
	redisClient := redis.NewClient(&redis.Options{
		Addr: cfg.RedisAddr, Password: cfg.RedisPassword, PoolSize: cfg.RedisPoolSize, MinIdleConns: cfg.RedisMinIdleConns,
		PoolTimeout: cfg.RedisPoolTimeout, DialTimeout: cfg.RedisDialTimeout, ReadTimeout: cfg.RedisReadTimeout, WriteTimeout: cfg.RedisWriteTimeout,
	})
	defer redisClient.Close()
	if err = redisClient.Ping(ctx).Err(); err != nil {
		logger.Error("connect redis", "error", err)
		os.Exit(1)
	}
	authService := auth.New(store, cfg.JWTSecret, cfg.AccessTokenTTL, cfg.RefreshTokenTTL)
	hub := realtime.NewHub()
	realtimeBridge := realtime.NewRedisBroadcaster(redisClient, hub, cfg.RealtimeChannel, cfg.InstanceID, logger)
	hub.SetBroadcaster(realtimeBridge)
	bridgeCtx, bridgeCancel := context.WithCancel(context.Background())
	defer bridgeCancel()
	go realtimeBridge.Run(bridgeCtx)
	// 升级扫描器可多实例运行；数据库 SKIP LOCKED 保证同一条策略只被一个实例应用。
	go runEscalationLoop(bridgeCtx, store, hub, logger)
	api := httpapi.New(store, authService, hub, realtime.NewPresence(redisClient, 45*time.Second), redisHealthChecker{client: redisClient}, cfg.AgentInternalToken, cfg.AlertWebhookToken, demoUser.ID, logger, cfg.CORSOrigins, httpapi.AlertIngestionOptions{
		AsyncEnabled: cfg.AlertAsyncEnabled, DefaultTenant: cfg.AlertDefaultTenant,
		DefaultRegion: cfg.AlertDefaultRegion, RawTopic: cfg.AlertRawTopic, InstanceID: cfg.InstanceID,
	})
	server := &http.Server{Addr: cfg.HTTPAddr, Handler: api.Handler(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second}
	go func() {
		logger.Info("relayops core listening", "addr", cfg.HTTPAddr)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server", "error", err)
			os.Exit(1)
		}
	}()
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	_ = server.Shutdown(shutdownCtx)
}

// runEscalationLoop 周期性领取到期的事件升级任务并发布房间事件，使多实例 Core 能推进超时策略。
func runEscalationLoop(ctx context.Context, store *storage.Store, hub *realtime.Hub, logger *slog.Logger) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			events, err := store.ProcessDueEscalations(ctx, 20)
			if err != nil {
				logger.Error("process incident escalations", "error", err)
				continue
			}
			for _, event := range events {
				hub.Publish(event)
			}
		}
	}
}

// healthcheck 是容器探针：只有 HTTP readiness 确认必需存储依赖可达时，Core 才算就绪。
func healthcheck() {
	client := http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get("http://127.0.0.1:8080/health/ready")
	if err != nil || resp.StatusCode != http.StatusOK {
		fmt.Fprintln(os.Stderr, "unhealthy")
		os.Exit(1)
	}
	_ = resp.Body.Close()
}
