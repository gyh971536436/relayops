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

func TestLoadAlertStreamConfiguration(t *testing.T) {
	t.Setenv("ALERT_ASYNC_ENABLED", "true")
	t.Setenv("ALERT_RAW_TOPIC", "custom.raw")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.AlertAsyncEnabled || cfg.AlertRawTopic != "custom.raw" || cfg.AlertNormalizedTopic == "" || cfg.AlertNormalizerGroup == "" {
		t.Fatalf("unexpected alert stream config: %#v", cfg)
	}
	if cfg.AlertGroupStrategy == "" || cfg.AlertGroupWait <= 0 || cfg.AlertTopologyWindow <= 0 {
		t.Fatalf("unexpected correlation config: %#v", cfg)
	}
}

func TestLoadRejectsMalformedAlertAsyncFlag(t *testing.T) {
	t.Setenv("ALERT_ASYNC_ENABLED", "sometimes")
	if _, err := Load(); err == nil {
		t.Fatal("malformed async flag accepted")
	}
}

func TestLoadRejectsNonPositiveCorrelationDuration(t *testing.T) {
	t.Setenv("ALERT_GROUP_WAIT", "0s")
	if _, err := Load(); err == nil {
		t.Fatal("non-positive group wait accepted")
	}
}
