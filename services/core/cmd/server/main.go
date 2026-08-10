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
	"github.com/relayops/relayops/services/core/internal/executionworker"
	"github.com/relayops/relayops/services/core/internal/executorclient"
	"github.com/relayops/relayops/services/core/internal/httpapi"
	"github.com/relayops/relayops/services/core/internal/realtime"
	"github.com/relayops/relayops/services/core/internal/storage"
)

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
	if err = store.EnsureDemoUser(ctx, cfg.DemoUserEmail, cfg.DemoUserPassword); err != nil {
		logger.Error("seed demo user", "error", err)
		os.Exit(1)
	}
	demoUser, err := store.FindUserByEmail(ctx, cfg.DemoUserEmail)
	if err == nil {
		_ = store.EnsureDemoIncident(ctx, demoUser.ID)
	}
	redisClient := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr, Password: cfg.RedisPassword})
	defer redisClient.Close()
	if err = redisClient.Ping(ctx).Err(); err != nil {
		logger.Error("connect redis", "error", err)
		os.Exit(1)
	}
	authService := auth.New(store, cfg.JWTSecret, cfg.AccessTokenTTL, cfg.RefreshTokenTTL)
	executorClient := executorclient.New(cfg.ExecutorBaseURL, cfg.ExecutorToken)
	hub := realtime.NewHub()
	api := httpapi.New(store, authService, hub, realtime.NewPresence(redisClient, 45*time.Second), cfg.AgentInternalToken, cfg.AlertWebhookToken, demoUser.ID, logger, cfg.CORSOrigins)
	workerCtx, workerCancel := context.WithCancel(context.Background())
	defer workerCancel()
	go executionworker.Run(workerCtx, store, executorClient, hub, logger)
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

func healthcheck() {
	client := http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get("http://127.0.0.1:8080/health/live")
	if err != nil || resp.StatusCode != http.StatusOK {
		fmt.Fprintln(os.Stderr, "unhealthy")
		os.Exit(1)
	}
	_ = resp.Body.Close()
}
