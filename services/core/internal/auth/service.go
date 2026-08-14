// service.go 实现密码认证、JWT 签发和 Refresh Token 轮换。
package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/relayops/relayops/services/core/internal/domain"
	"golang.org/x/crypto/bcrypt"
)

type Repository interface {
	FindUserByEmail(context.Context, string) (domain.User, error)
	FindUserByID(context.Context, string) (domain.User, error)
	StoreRefreshToken(context.Context, string, []byte, time.Time) error
	RotateRefreshToken(context.Context, []byte, []byte, time.Time) (domain.User, error)
}

type Service struct {
	repo       Repository
	secret     []byte
	accessTTL  time.Duration
	refreshTTL time.Duration
	now        func() time.Time
}

type Tokens struct {
	AccessToken  string      `json:"access_token"`
	RefreshToken string      `json:"refresh_token"`
	ExpiresAt    time.Time   `json:"expires_at"`
	User         domain.User `json:"user"`
}

type Claims struct {
	Email       string `json:"email"`
	DisplayName string `json:"display_name"`
	TokenType   string `json:"token_type"`
	SystemRole  string `json:"system_role"`
	jwt.RegisteredClaims
}

// New 构造认证服务，绑定用户仓储、JWT 密钥与令牌 TTL。
func New(repo Repository, secret string, accessTTL, refreshTTL time.Duration) *Service {
	return &Service{repo: repo, secret: []byte(secret), accessTTL: accessTTL, refreshTTL: refreshTTL, now: time.Now}
}

// Login 校验邮箱密码并签发 Access/Refresh Token。
func (s *Service) Login(ctx context.Context, email, password string) (Tokens, error) {
	user, err := s.repo.FindUserByEmail(ctx, strings.ToLower(strings.TrimSpace(email)))
	if err != nil || bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(password)) != nil {
		return Tokens{}, domain.ErrUnauthorized
	}
	return s.issue(ctx, user, nil)
}

// Refresh 轮换 Refresh Token 并签发新的 Access Token，防止令牌重放。
func (s *Service) Refresh(ctx context.Context, refreshToken string) (Tokens, error) {
	oldHash := hashToken(refreshToken)
	plain, newHash, err := newRefreshToken()
	if err != nil {
		return Tokens{}, err
	}
	expires := s.now().Add(s.refreshTTL)
	user, err := s.repo.RotateRefreshToken(ctx, oldHash, newHash, expires)
	if err != nil {
		return Tokens{}, domain.ErrUnauthorized
	}
	return s.issue(ctx, user, &plain)
}

// ParseAccessToken 校验 JWT Access Token 并还原用户身份，供 HTTP 鉴权中间件使用。
func (s *Service) ParseAccessToken(raw string) (domain.User, error) {
	claims := &Claims{}
	token, err := jwt.ParseWithClaims(raw, claims, func(token *jwt.Token) (any, error) {
		if token.Method.Alg() != jwt.SigningMethodHS256.Alg() {
			return nil, fmt.Errorf("unexpected signing method")
		}
		return s.secret, nil
	})
	if err != nil || !token.Valid || claims.TokenType != "access" || claims.Subject == "" {
		return domain.User{}, domain.ErrUnauthorized
	}
	return domain.User{ID: claims.Subject, Email: claims.Email, DisplayName: claims.DisplayName, SystemRole: claims.SystemRole}, nil
}

// issue 签发 Access Token，并在需要时生成/持久化 Refresh Token。
func (s *Service) issue(ctx context.Context, user domain.User, suppliedRefresh *string) (Tokens, error) {
	now := s.now()
	expires := now.Add(s.accessTTL)
	claims := Claims{
		Email: user.Email, DisplayName: user.DisplayName, TokenType: "access", SystemRole: user.SystemRole,
		RegisteredClaims: jwt.RegisteredClaims{
			Subject: user.ID, IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(expires),
		},
	}
	access, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(s.secret)
	if err != nil {
		return Tokens{}, err
	}

	refresh := ""
	if suppliedRefresh != nil {
		refresh = *suppliedRefresh
	} else {
		plain, hashed, err := newRefreshToken()
		if err != nil {
			return Tokens{}, err
		}
		if err := s.repo.StoreRefreshToken(ctx, user.ID, hashed, now.Add(s.refreshTTL)); err != nil {
			return Tokens{}, err
		}
		refresh = plain
	}
	user.PasswordHash = ""
	return Tokens{AccessToken: access, RefreshToken: refresh, ExpiresAt: expires, User: user}, nil
}

// newRefreshToken 生成随机 Refresh Token 及其哈希，明文只发给客户端。
func newRefreshToken() (string, []byte, error) {
	buffer := make([]byte, 32)
	if _, err := rand.Read(buffer); err != nil {
		return "", nil, err
	}
	plain := base64.RawURLEncoding.EncodeToString(buffer)
	return plain, hashToken(plain), nil
}

// hashToken 对 Refresh Token 做 SHA-256，数据库只存哈希。
func hashToken(value string) []byte {
	hash := sha256.Sum256([]byte(value))
	return hash[:]
}
