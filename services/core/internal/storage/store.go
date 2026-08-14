// store.go 管理 PostgreSQL 连接池、迁移、连接配置和 Core/Worker 共用的数据库方法。
package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/crypto/bcrypt"

	"github.com/relayops/relayops/services/core/internal/domain"
)

type Store struct {
	pool           *pgxpool.Pool
	agentScheduler AgentSchedulerPolicy
}

type AgentSchedulerPolicy struct {
	GlobalActive  int
	TenantActive  int
	GlobalQueue   int
	TenantQueue   int
	AgingInterval time.Duration
}

// ConfigureAgentScheduler 写入 Agent 调度配额与老化策略。Core 启动后用它约束 ClaimAgentTask 的全局/租户并发上限。
func (s *Store) ConfigureAgentScheduler(policy AgentSchedulerPolicy) {
	s.agentScheduler = policy
}

type PoolConfig struct {
	MaxConns, MinConns                                                  int32
	ConnectTimeout, MaxConnLifetime, MaxConnIdleTime, HealthCheckPeriod time.Duration
}

// Open 使用默认连接池参数打开 PostgreSQL。Core 与 Worker 进程入口都通过它拿到共用 Store。
func Open(ctx context.Context, databaseURL string) (*Store, error) {
	return OpenWithPoolConfig(ctx, databaseURL, PoolConfig{MaxConns: 20, MinConns: 2, ConnectTimeout: 5 * time.Second, MaxConnLifetime: 30 * time.Minute, MaxConnIdleTime: 5 * time.Minute, HealthCheckPeriod: 30 * time.Second})
}

// OpenWithPoolConfig 按指定连接池参数建立并探测 PostgreSQL。生产环境用它调整 MaxConns、空闲超时等，避免默认值不适合负载。
func OpenWithPoolConfig(ctx context.Context, databaseURL string, settings PoolConfig) (*Store, error) {
	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, err
	}
	if settings.MaxConns < 1 {
		settings.MaxConns = 20
	}
	if settings.MinConns < 0 || settings.MinConns > settings.MaxConns {
		settings.MinConns = 2
	}
	config.MaxConns = settings.MaxConns
	config.MinConns = settings.MinConns
	config.ConnConfig.ConnectTimeout = settings.ConnectTimeout
	config.MaxConnLifetime = settings.MaxConnLifetime
	config.MaxConnIdleTime = settings.MaxConnIdleTime
	config.HealthCheckPeriod = settings.HealthCheckPeriod
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return &Store{pool: pool}, nil
}

// PoolStats 返回当前连接池占用与空闲统计。PrometheusSnapshot 用它输出 relayops_db_pool_* 指标。
func (s *Store) PoolStats() *pgxpool.Stat { return s.pool.Stat() }

// Close 关闭 PostgreSQL 连接池。进程退出前释放连接，避免泄漏。
func (s *Store) Close() { s.pool.Close() }

// Ping 探测数据库是否可达。健康检查与启动就绪依赖它确认 Core 能访问 PostgreSQL。
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// Migrate 在 Advisory Lock 下按文件名顺序应用 SQL 迁移。多实例启动时串行化 schema 变更，避免争抢 schema_migrations 主键。
func (s *Store) Migrate(ctx context.Context, directory string) error {
	// Advisory Lock 把所有 Core 实例的迁移串行化；锁绑定独立连接，进程退出时 PostgreSQL 自动释放。
	// 这样双实例首次启动不会同时执行同一版本并争抢 schema_migrations 主键。
	lockConn, err := s.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer lockConn.Release()
	if _, err = lockConn.Exec(ctx, `SELECT pg_advisory_lock(hashtext('relayops_schema_migrations'))`); err != nil {
		return err
	}
	defer func() {
		_, _ = lockConn.Exec(context.Background(), `SELECT pg_advisory_unlock(hashtext('relayops_schema_migrations'))`)
	}()
	if _, err := s.pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())`); err != nil {
		return err
	}
	files, err := filepath.Glob(filepath.Join(directory, "*.sql"))
	if err != nil {
		return err
	}
	sort.Strings(files)
	for _, path := range files {
		version := filepath.Base(path)
		var exists bool
		if err := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version=$1)`, version).Scan(&exists); err != nil {
			return err
		}
		if exists {
			continue
		}
		body, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return err
		}
		// pgconn.Exec 使用 PostgreSQL simple protocol，特意支持多语句迁移文件；
		// 应用查询仍使用 pgx 的 prepared mode。
		if _, err = tx.Conn().PgConn().Exec(ctx, string(body)).ReadAll(); err == nil {
			_, err = tx.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES($1)`, version)
		}
		if err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("apply migration %s: %w", version, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
	}
	return nil
}

// EnsureDemoUser 幂等写入演示管理员账号。本地与演示环境用它保证能登录并具备 ADMIN 权限。
func (s *Store) EnsureDemoUser(ctx context.Context, email, password string) error {
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, `INSERT INTO users(email, display_name, password_hash,system_role)
		VALUES(lower($1), 'Lin Chen', $2,'ADMIN') ON CONFLICT(email) DO UPDATE
		SET system_role='ADMIN',password_hash=EXCLUDED.password_hash`, email, string(hash))
	return err
}

// translate 把 PostgreSQL 无行/唯一冲突映射为领域错误。上层 API 据此返回 404 或 409，而不是泄露驱动细节。
func translate(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ErrNotFound
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return domain.ErrConflict
	}
	return err
}
