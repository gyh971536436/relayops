package auth

import (
	"context"
	"testing"
	"time"

	"github.com/relayops/relayops/services/core/internal/domain"
	"golang.org/x/crypto/bcrypt"
)

type fakeRepository struct {
	user domain.User
	hash []byte
}

func (f *fakeRepository) FindUserByEmail(context.Context, string) (domain.User, error) {
	return f.user, nil
}
func (f *fakeRepository) FindUserByID(context.Context, string) (domain.User, error) {
	return f.user, nil
}
func (f *fakeRepository) StoreRefreshToken(_ context.Context, _ string, hash []byte, _ time.Time) error {
	f.hash = hash
	return nil
}
func (f *fakeRepository) RotateRefreshToken(context.Context, []byte, []byte, time.Time) (domain.User, error) {
	return f.user, nil
}

func TestLoginIssuesParseableAccessToken(t *testing.T) {
	hash, _ := bcrypt.GenerateFromPassword([]byte("correct-password"), bcrypt.MinCost)
	repo := &fakeRepository{user: domain.User{ID: "user-1", Email: "demo@example.com", DisplayName: "Demo", PasswordHash: string(hash)}}
	service := New(repo, "01234567890123456789012345678901", time.Minute, time.Hour)
	tokens, err := service.Login(context.Background(), "demo@example.com", "correct-password")
	if err != nil {
		t.Fatal(err)
	}
	user, err := service.ParseAccessToken(tokens.AccessToken)
	if err != nil {
		t.Fatal(err)
	}
	if user.ID != "user-1" || tokens.RefreshToken == "" || len(repo.hash) == 0 {
		t.Fatalf("invalid tokens: %+v", tokens)
	}
}

func TestLoginRejectsWrongPassword(t *testing.T) {
	hash, _ := bcrypt.GenerateFromPassword([]byte("correct-password"), bcrypt.MinCost)
	service := New(&fakeRepository{user: domain.User{PasswordHash: string(hash)}}, "01234567890123456789012345678901", time.Minute, time.Hour)
	if _, err := service.Login(context.Background(), "demo@example.com", "wrong"); err != domain.ErrUnauthorized {
		t.Fatalf("err=%v", err)
	}
}
