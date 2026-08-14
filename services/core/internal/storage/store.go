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

func (s *Store) ConfigureAgentScheduler(policy AgentSchedulerPolicy) {
	s.agentScheduler = policy
}

type PoolConfig struct {
	MaxConns, MinConns                                                  int32
	ConnectTimeout, MaxConnLifetime, MaxConnIdleTime, HealthCheckPeriod time.Duration
}

func Open(ctx context.Context, databaseURL string) (*Store, error) {
	return OpenWithPoolConfig(ctx, databaseURL, PoolConfig{MaxConns: 20, MinConns: 2, ConnectTimeout: 5 * time.Second, MaxConnLifetime: 30 * time.Minute, MaxConnIdleTime: 5 * time.Minute, HealthCheckPeriod: 30 * time.Second})
}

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

func (s *Store) PoolStats() *pgxpool.Stat { return s.pool.Stat() }

func (s *Store) Close()                         { s.pool.Close() }
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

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
