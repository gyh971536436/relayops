package config

import (
	"fmt"
	"os"
	"strings"
	"time"
)

type Config struct {
	HTTPAddr           string
	DatabaseURL        string
	RedisAddr          string
	RedisPassword      string
	KafkaBrokers       []string
	JWTSecret          string
	AccessTokenTTL     time.Duration
	RefreshTokenTTL    time.Duration
	CORSOrigins        []string
	DemoUserEmail      string
	DemoUserPassword   string
	AgentBaseURL       string
	CoreCallbackURL    string
	AgentInternalToken string
	ExecutorBaseURL    string
	ExecutorToken      string
}

func Load() (Config, error) {
	accessTTL, err := time.ParseDuration(env("ACCESS_TOKEN_TTL", "15m"))
	if err != nil {
		return Config{}, fmt.Errorf("parse ACCESS_TOKEN_TTL: %w", err)
	}
	refreshTTL, err := time.ParseDuration(env("REFRESH_TOKEN_TTL", "168h"))
	if err != nil {
		return Config{}, fmt.Errorf("parse REFRESH_TOKEN_TTL: %w", err)
	}

	cfg := Config{
		HTTPAddr:           env("HTTP_ADDR", ":8080"),
		DatabaseURL:        env("DATABASE_URL", "postgres://relayops:relayops@localhost:5432/relayops?sslmode=disable"),
		RedisAddr:          env("REDIS_ADDR", "localhost:6379"),
		RedisPassword:      os.Getenv("REDIS_PASSWORD"),
		KafkaBrokers:       splitCSV(env("KAFKA_BROKERS", "localhost:9092")),
		JWTSecret:          env("JWT_SECRET", "local-development-secret-change-me"),
		AccessTokenTTL:     accessTTL,
		RefreshTokenTTL:    refreshTTL,
		CORSOrigins:        splitCSV(env("CORS_ORIGINS", "http://localhost:3000")),
		DemoUserEmail:      strings.ToLower(env("DEMO_USER_EMAIL", "demo@relayops.local")),
		DemoUserPassword:   env("DEMO_USER_PASSWORD", "relayops-demo"),
		AgentBaseURL:       env("AGENT_BASE_URL", "http://localhost:8000"),
		CoreCallbackURL:    env("CORE_CALLBACK_BASE_URL", "http://localhost:8080"),
		AgentInternalToken: env("AGENT_INTERNAL_TOKEN", "local-agent-callback-secret"),
		ExecutorBaseURL:    env("EXECUTOR_BASE_URL", "http://localhost:8070"),
		ExecutorToken:      env("EXECUTOR_INTERNAL_TOKEN", "local-executor-secret"),
	}
	if len(cfg.JWTSecret) < 32 {
		return Config{}, fmt.Errorf("JWT_SECRET must be at least 32 characters")
	}
	return cfg, nil
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func splitCSV(value string) []string {
	var values []string
	for _, item := range strings.Split(value, ",") {
		if trimmed := strings.TrimSpace(item); trimmed != "" {
			values = append(values, trimmed)
		}
	}
	return values
}
