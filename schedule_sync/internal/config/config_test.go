package config

import (
	"net/url"
	"testing"
	"time"
)

func TestLoadRetainsFormatterGroupAndNeonDefaults(t *testing.T) {
	setRequired(t)
	t.Setenv("KAFKA_WEEK_CONSUMER_GROUP", "")
	t.Setenv("NEON_BASE_URL", "")
	t.Setenv("NEON_LEAGUE", "")
	t.Setenv("SCHEDULE_SYNC_INTERVAL", "")
	t.Setenv("SCHEDULE_RETRY_INTERVAL", "")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Group != "discord-kafka-week-formatter" || cfg.NeonBaseURL != "https://neonsportz.com" || cfg.League != "MEGA" || cfg.SyncInterval != 24*time.Hour || cfg.RetryInterval != 30*time.Second {
		t.Fatalf("unexpected group or schedule defaults: %s %s %s %s %s", cfg.Group, cfg.NeonBaseURL, cfg.League, cfg.SyncInterval, cfg.RetryInterval)
	}
	dsn, err := url.Parse(cfg.PostgresDSN())
	if err != nil {
		t.Fatal(err)
	}
	if password, _ := dsn.User.Password(); password != "pass:#?@" {
		t.Fatal("PostgresDSN did not preserve password characters")
	}
}

func TestLoadRejectsNonPositiveRetryInterval(t *testing.T) {
	setRequired(t)
	t.Setenv("SCHEDULE_RETRY_INTERVAL", "0s")
	if _, err := Load(); err == nil {
		t.Fatal("Load accepted a zero retry interval")
	}
}

func setRequired(t *testing.T) {
	t.Helper()
	for key, value := range map[string]string{
		"KAFKA_BROKERS": "kafka:9092", "KAFKA_WEEK_TOPIC": "week", "KAFKA_SCHEDULE_CONFIRMED_TOPIC": "confirmed",
		"POSTGRES_HOST": "postgres", "POSTGRES_USER": "user", "POSTGRES_PASSWORD": "pass:#?@", "POSTGRES_DB": "db",
	} {
		t.Setenv(key, value)
	}
}
