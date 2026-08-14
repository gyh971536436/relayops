// config.go 解析环境配置，并在服务启动前校验连接池、超时和安全不变量。
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	HTTPAddr                  string
	DatabaseURL               string
	RedisAddr                 string
	RedisPassword             string
	KafkaBrokers              []string
	JWTSecret                 string
	AccessTokenTTL            time.Duration
	RefreshTokenTTL           time.Duration
	CORSOrigins               []string
	DemoUserEmail             string
	DemoUserPassword          string
	AgentInternalToken        string
	AlertWebhookToken         string
	AlertAsyncEnabled         bool
	AlertDefaultTenant        string
	AlertDefaultRegion        string
	AlertRawTopic             string
	AlertNormalizedTopic      string
	AlertRawRetryTopic        string
	AlertNormalizedRetryTopic string
	AlertDLQTopic             string
	AlertNormalizerGroup      string
	AlertProjectorGroup       string
	AlertGroupStrategy        string
	AlertGroupLabels          []string
	AlertGroupWait            time.Duration
	AlertGroupInterval        time.Duration
	AlertRepeatInterval       time.Duration
	AlertTopologyWindow       time.Duration
	AgentGlobalActive         int
	AgentTenantActive         int
	AgentGlobalQueue          int
	AgentTenantQueue          int
	AgentPriorityAging        time.Duration
	ExecutorBaseURL           string
	ExecutorToken             string
	DBMaxConns                int
	DBMinConns                int
	DBConnectTimeout          time.Duration
	DBMaxConnLifetime         time.Duration
	DBMaxConnIdleTime         time.Duration
	DBHealthCheck             time.Duration
	RedisPoolSize             int
	RedisMinIdleConns         int
	RedisPoolTimeout          time.Duration
	RedisDialTimeout          time.Duration
	RedisReadTimeout          time.Duration
	RedisWriteTimeout         time.Duration
	InstanceID                string
	RealtimeChannel           string
	ExecutionPoll             time.Duration
	ExecutionLease            time.Duration
	HeartbeatStaleAfter       time.Duration
	KafkaGroupID              string
	KafkaTopic                string
	KafkaRetryTopic           string
	KafkaDLQTopic             string
}

// Load 从环境变量解析并校验全部 Core 配置，启动前拦住非法连接池与安全不变量。
func Load() (Config, error) {
	accessTTL, err := time.ParseDuration(env("ACCESS_TOKEN_TTL", "15m"))
	if err != nil {
		return Config{}, fmt.Errorf("parse ACCESS_TOKEN_TTL: %w", err)
	}
	refreshTTL, err := time.ParseDuration(env("REFRESH_TOKEN_TTL", "168h"))
	if err != nil {
		return Config{}, fmt.Errorf("parse REFRESH_TOKEN_TTL: %w", err)
	}
	// parseDuration 解析时长环境变量。
	parseDuration := func(key, fallback string) (time.Duration, error) {
		value, parseErr := time.ParseDuration(env(key, fallback))
		if parseErr != nil {
			return 0, fmt.Errorf("parse %s: %w", key, parseErr)
		}
		return value, nil
	}
	dbConnectTimeout, err := parseDuration("DB_CONNECT_TIMEOUT", "5s")
	if err != nil {
		return Config{}, err
	}
	dbMaxLifetime, err := parseDuration("DB_MAX_CONN_LIFETIME", "30m")
	if err != nil {
		return Config{}, err
	}
	dbMaxIdle, err := parseDuration("DB_MAX_CONN_IDLE_TIME", "5m")
	if err != nil {
		return Config{}, err
	}
	dbHealthCheck, err := parseDuration("DB_HEALTH_CHECK_PERIOD", "30s")
	if err != nil {
		return Config{}, err
	}
	redisPoolTimeout, err := parseDuration("REDIS_POOL_TIMEOUT", "4s")
	if err != nil {
		return Config{}, err
	}
	redisDialTimeout, err := parseDuration("REDIS_DIAL_TIMEOUT", "5s")
	if err != nil {
		return Config{}, err
	}
	redisReadTimeout, err := parseDuration("REDIS_READ_TIMEOUT", "3s")
	if err != nil {
		return Config{}, err
	}
	redisWriteTimeout, err := parseDuration("REDIS_WRITE_TIMEOUT", "3s")
	if err != nil {
		return Config{}, err
	}
	executionPoll, err := parseDuration("EXECUTION_POLL_INTERVAL", "500ms")
	if err != nil {
		return Config{}, err
	}
	executionLease, err := parseDuration("EXECUTION_LEASE", "30s")
	if err != nil {
		return Config{}, err
	}
	heartbeatStaleAfter, err := parseDuration("HEARTBEAT_STALE_AFTER", "30s")
	if err != nil {
		return Config{}, err
	}
	alertGroupWait, err := parseDuration("ALERT_GROUP_WAIT", "5s")
	if err != nil {
		return Config{}, err
	}
	alertGroupInterval, err := parseDuration("ALERT_GROUP_INTERVAL", "5m")
	if err != nil {
		return Config{}, err
	}
	alertRepeatInterval, err := parseDuration("ALERT_REPEAT_INTERVAL", "4h")
	if err != nil {
		return Config{}, err
	}
	alertTopologyWindow, err := parseDuration("ALERT_TOPOLOGY_WINDOW", "10m")
	if err != nil {
		return Config{}, err
	}
	agentPriorityAging, err := parseDuration("AGENT_PRIORITY_AGING_INTERVAL", "30s")
	if err != nil {
		return Config{}, err
	}
	// parseInt 解析整数环境变量。
	parseInt := func(key string, fallback int) (int, error) {
		value, parseErr := strconv.Atoi(env(key, fmt.Sprintf("%d", fallback)))
		if parseErr != nil {
			return 0, fmt.Errorf("parse %s: %w", key, parseErr)
		}
		return value, nil
	}
	// parseBool 解析布尔环境变量。
	parseBool := func(key string, fallback bool) (bool, error) {
		value := os.Getenv(key)
		if value == "" {
			return fallback, nil
		}
		parsed, parseErr := strconv.ParseBool(value)
		if parseErr != nil {
			return false, fmt.Errorf("parse %s: %w", key, parseErr)
		}
		return parsed, nil
	}
	alertAsyncEnabled, err := parseBool("ALERT_ASYNC_ENABLED", false)
	if err != nil {
		return Config{}, err
	}
	dbMaxConns, err := parseInt("DB_MAX_CONNS", 20)
	if err != nil {
		return Config{}, err
	}
	dbMinConns, err := parseInt("DB_MIN_CONNS", 2)
	if err != nil {
		return Config{}, err
	}
	redisPoolSize, err := parseInt("REDIS_POOL_SIZE", 20)
	if err != nil {
		return Config{}, err
	}
	redisMinIdle, err := parseInt("REDIS_MIN_IDLE_CONNS", 2)
	if err != nil {
		return Config{}, err
	}
	agentGlobalActive, err := parseInt("AGENT_GLOBAL_ACTIVE_RUNS", 100)
	if err != nil {
		return Config{}, err
	}
	agentTenantActive, err := parseInt("AGENT_TENANT_ACTIVE_RUNS", 20)
	if err != nil {
		return Config{}, err
	}
	agentGlobalQueue, err := parseInt("AGENT_GLOBAL_QUEUE_CAPACITY", 500)
	if err != nil {
		return Config{}, err
	}
	agentTenantQueue, err := parseInt("AGENT_TENANT_QUEUE_CAPACITY", 100)
	if err != nil {
		return Config{}, err
	}

	cfg := Config{
		HTTPAddr:                  env("HTTP_ADDR", ":8080"),
		DatabaseURL:               env("DATABASE_URL", "postgres://relayops:relayops@localhost:5432/relayops?sslmode=disable"),
		RedisAddr:                 env("REDIS_ADDR", "localhost:6379"),
		RedisPassword:             os.Getenv("REDIS_PASSWORD"),
		KafkaBrokers:              splitCSV(env("KAFKA_BROKERS", "localhost:9092")),
		JWTSecret:                 env("JWT_SECRET", "local-development-secret-change-me"),
		AccessTokenTTL:            accessTTL,
		RefreshTokenTTL:           refreshTTL,
		CORSOrigins:               splitCSV(env("CORS_ORIGINS", "http://localhost:3000")),
		DemoUserEmail:             strings.ToLower(env("DEMO_USER_EMAIL", "demo@relayops.local")),
		DemoUserPassword:          env("DEMO_USER_PASSWORD", "relayops-demo"),
		AgentInternalToken:        env("AGENT_INTERNAL_TOKEN", "local-agent-callback-secret"),
		AlertWebhookToken:         env("ALERT_WEBHOOK_TOKEN", "local-alert-webhook-secret"),
		AlertAsyncEnabled:         alertAsyncEnabled,
		AlertDefaultTenant:        env("ALERT_DEFAULT_TENANT", "default"),
		AlertDefaultRegion:        env("ALERT_DEFAULT_REGION", "local"),
		AlertRawTopic:             env("ALERT_RAW_TOPIC", "alerts.raw.v1"),
		AlertNormalizedTopic:      env("ALERT_NORMALIZED_TOPIC", "alerts.normalized.v1"),
		AlertRawRetryTopic:        env("ALERT_RAW_RETRY_TOPIC", "alerts.raw.v1.retry"),
		AlertNormalizedRetryTopic: env("ALERT_NORMALIZED_RETRY_TOPIC", "alerts.normalized.v1.retry"),
		AlertDLQTopic:             env("ALERT_DLQ_TOPIC", "alerts.dlq.v1"),
		AlertNormalizerGroup:      env("ALERT_NORMALIZER_GROUP", "relayops-alert-normalizer-v1"),
		AlertProjectorGroup:       env("ALERT_PROJECTOR_GROUP", "relayops-alert-projector-v1"),
		AlertGroupStrategy:        env("ALERT_GROUP_STRATEGY", "deterministic-v1"),
		AlertGroupLabels:          splitCSV(env("ALERT_GROUP_LABELS", "cluster,namespace")),
		AlertGroupWait:            alertGroupWait,
		AlertGroupInterval:        alertGroupInterval,
		AlertRepeatInterval:       alertRepeatInterval,
		AlertTopologyWindow:       alertTopologyWindow,
		AgentGlobalActive:         agentGlobalActive,
		AgentTenantActive:         agentTenantActive,
		AgentGlobalQueue:          agentGlobalQueue,
		AgentTenantQueue:          agentTenantQueue,
		AgentPriorityAging:        agentPriorityAging,
		ExecutorBaseURL:           env("EXECUTOR_BASE_URL", "http://localhost:8070"),
		ExecutorToken:             env("EXECUTOR_INTERNAL_TOKEN", "local-executor-secret"),
		DBMaxConns:                dbMaxConns,
		DBMinConns:                dbMinConns,
		DBConnectTimeout:          dbConnectTimeout,
		DBMaxConnLifetime:         dbMaxLifetime,
		DBMaxConnIdleTime:         dbMaxIdle,
		DBHealthCheck:             dbHealthCheck,
		RedisPoolSize:             redisPoolSize,
		RedisMinIdleConns:         redisMinIdle,
		RedisPoolTimeout:          redisPoolTimeout,
		RedisDialTimeout:          redisDialTimeout,
		RedisReadTimeout:          redisReadTimeout,
		RedisWriteTimeout:         redisWriteTimeout,
		InstanceID:                env("INSTANCE_ID", hostname("relayops")),
		RealtimeChannel:           env("REALTIME_REDIS_CHANNEL", "relayops:room-events:v1"),
		ExecutionPoll:             executionPoll,
		ExecutionLease:            executionLease,
		HeartbeatStaleAfter:       heartbeatStaleAfter,
		KafkaGroupID:              env("KAFKA_CONSUMER_GROUP", "relayops-room-projection"),
		KafkaTopic:                env("KAFKA_TOPIC", "relayops.room-events"),
		KafkaRetryTopic:           env("KAFKA_RETRY_TOPIC", "relayops.room-events.retry"),
		KafkaDLQTopic:             env("KAFKA_DLQ_TOPIC", "relayops.room-events.dlq"),
	}
	if len(cfg.JWTSecret) < 32 {
		return Config{}, fmt.Errorf("JWT_SECRET must be at least 32 characters")
	}
	if cfg.DBMaxConns < 1 || cfg.DBMinConns < 0 || cfg.DBMinConns > cfg.DBMaxConns {
		return Config{}, fmt.Errorf("invalid database pool bounds")
	}
	if cfg.RedisPoolSize < 1 || cfg.RedisMinIdleConns < 0 || cfg.RedisMinIdleConns > cfg.RedisPoolSize {
		return Config{}, fmt.Errorf("invalid redis pool bounds")
	}
	if cfg.AlertGroupWait <= 0 || cfg.AlertGroupInterval <= 0 || cfg.AlertRepeatInterval <= 0 || cfg.AlertTopologyWindow <= 0 {
		return Config{}, fmt.Errorf("alert correlation durations must be positive")
	}
	if cfg.AgentGlobalActive < 1 || cfg.AgentTenantActive < 1 || cfg.AgentTenantActive > cfg.AgentGlobalActive ||
		cfg.AgentGlobalQueue < cfg.AgentGlobalActive || cfg.AgentTenantQueue < cfg.AgentTenantActive || cfg.AgentPriorityAging <= 0 {
		return Config{}, fmt.Errorf("invalid agent scheduler bounds")
	}
	// Executor HTTP 最长等待 8 秒；Lease 必须留出提交结果的余量，避免调用尚未返回就被其他 Worker 重领。
	if cfg.ExecutionLease < 15*time.Second {
		return Config{}, fmt.Errorf("EXECUTION_LEASE must be at least 15s")
	}
	return cfg, nil
}

// env 读取环境变量，空值时返回默认。
func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

// splitCSV 把逗号分隔字符串拆成列表，用于 Broker、CORS 等配置。
func splitCSV(value string) []string {
	var values []string
	for _, item := range strings.Split(value, ",") {
		if trimmed := strings.TrimSpace(item); trimmed != "" {
			values = append(values, trimmed)
		}
	}
	return values
}

// hostname 读取本机名作为实例 ID 回退值。
func hostname(fallback string) string {
	value, err := os.Hostname()
	if err != nil || strings.TrimSpace(value) == "" {
		return fallback
	}
	return value
}
