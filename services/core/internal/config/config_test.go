package config

import "testing"

func TestLoadPoolConfiguration(t *testing.T) {
	t.Setenv("DB_MAX_CONNS", "40")
	t.Setenv("DB_MIN_CONNS", "4")
	t.Setenv("REDIS_POOL_SIZE", "30")
	t.Setenv("REDIS_MIN_IDLE_CONNS", "3")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DBMaxConns != 40 || cfg.DBMinConns != 4 || cfg.RedisPoolSize != 30 || cfg.RedisMinIdleConns != 3 {
		t.Fatalf("unexpected pool config: %#v", cfg)
	}
}

func TestLoadRejectsInvalidPoolBounds(t *testing.T) {
	t.Setenv("DB_MAX_CONNS", "2")
	t.Setenv("DB_MIN_CONNS", "3")
	if _, err := Load(); err == nil {
		t.Fatal("invalid database pool bounds accepted")
	}
}

func TestLoadRejectsMalformedPoolSize(t *testing.T) {
	t.Setenv("REDIS_POOL_SIZE", "many")
	if _, err := Load(); err == nil {
		t.Fatal("malformed pool size accepted")
	}
}
