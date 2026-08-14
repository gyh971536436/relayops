// auth.go 持久化用户、Refresh Token 哈希和登录会话状态。
package storage

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/relayops/relayops/services/core/internal/domain"
)

// FindUserByEmail 按邮箱查找用户（含密码哈希）。登录接口用它校验凭据。
func (s *Store) FindUserByEmail(ctx context.Context, email string) (domain.User, error) {
	var user domain.User
	err := s.pool.QueryRow(ctx, `SELECT id, email, display_name, password_hash, created_at, system_role
		FROM users WHERE email=lower($1)`, email).Scan(&user.ID, &user.Email, &user.DisplayName, &user.PasswordHash, &user.CreatedAt, &user.SystemRole)
	return user, translate(err)
}

// FindUserByID 按用户 ID 加载账号。鉴权中间件与刷新会话用它还原当前用户。
func (s *Store) FindUserByID(ctx context.Context, id string) (domain.User, error) {
	var user domain.User
	err := s.pool.QueryRow(ctx, `SELECT id, email, display_name, password_hash, created_at, system_role
		FROM users WHERE id=$1`, id).Scan(&user.ID, &user.Email, &user.DisplayName, &user.PasswordHash, &user.CreatedAt, &user.SystemRole)
	return user, translate(err)
}

// StoreRefreshToken 写入 Refresh Token 哈希与过期时间。登录成功后用它支持后续无密码续期。
func (s *Store) StoreRefreshToken(ctx context.Context, userID string, tokenHash []byte, expiresAt time.Time) error {
	_, err := s.pool.Exec(ctx, `INSERT INTO refresh_tokens(user_id, token_hash, expires_at) VALUES($1,$2,$3)`, userID, tokenHash, expiresAt)
	return err
}

// RotateRefreshToken 撤销旧 Refresh Token 并写入新哈希。刷新接口用它轮换会话，防止令牌重放。
func (s *Store) RotateRefreshToken(ctx context.Context, oldHash, newHash []byte, expiresAt time.Time) (domain.User, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.User{}, err
	}
	defer tx.Rollback(ctx)
	var user domain.User
	err = tx.QueryRow(ctx, `UPDATE refresh_tokens rt SET revoked_at=now()
		FROM users u WHERE rt.user_id=u.id AND rt.token_hash=$1 AND rt.revoked_at IS NULL AND rt.expires_at>now()
		RETURNING u.id,u.email,u.display_name,u.password_hash,u.created_at,u.system_role`, oldHash).
		Scan(&user.ID, &user.Email, &user.DisplayName, &user.PasswordHash, &user.CreatedAt, &user.SystemRole)
	if err != nil {
		return domain.User{}, translate(err)
	}
	if _, err = tx.Exec(ctx, `INSERT INTO refresh_tokens(user_id,token_hash,expires_at) VALUES($1,$2,$3)`, user.ID, newHash, expiresAt); err != nil {
		return domain.User{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return domain.User{}, err
	}
	return user, nil
}
