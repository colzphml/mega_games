package config

import (
	"testing"
	"time"

	kafka "github.com/segmentio/kafka-go"
)

func TestLoadConfirmedConfiguration(t *testing.T) {
	setSenderEnv(t)
	t.Setenv("KAFKA_SCHEDULE_CONFIRMED_TOPIC", "confirmed")
	t.Setenv("KAFKA_SCHEDULE_CONFIRMED_GROUP", "confirmed-migration")
	t.Setenv("KAFKA_SCHEDULE_CONFIRMED_START_OFFSET", "last")
	t.Setenv("KAFKA_WEEK_TOPIC", "events")
	t.Setenv("WEEK_ANNOUNCE_DEADLINE", "20h")
	t.Setenv("SCHEDULE_CONFIRMATION_MAX_AGE", "4m")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.KafkaTopic != "confirmed" || cfg.KafkaConsumerGroup != "confirmed-migration" ||
		cfg.KafkaStartOffset != kafka.FirstOffset || cfg.KafkaRecheckTopic != "events" ||
		cfg.ConfirmationMaxAge != 4*time.Minute || cfg.AnnounceDeadline != 20*time.Hour {
		t.Fatalf("incorrect confirmed configuration: %+v", cfg)
	}
}

func TestConfirmedConfigurationRequiresValidFreshnessAndRecheckTopic(t *testing.T) {
	setSenderEnv(t)
	t.Setenv("KAFKA_SCHEDULE_CONFIRMED_TOPIC", "confirmed")
	t.Setenv("KAFKA_WEEK_TOPIC", "")
	if _, err := Load(); err == nil {
		t.Fatal("missing recheck topic was accepted")
	}
	t.Setenv("KAFKA_WEEK_TOPIC", "events")
	t.Setenv("SCHEDULE_CONFIRMATION_MAX_AGE", "0s")
	if _, err := Load(); err == nil {
		t.Fatal("zero freshness was accepted")
	}
}

func setSenderEnv(t *testing.T) {
	t.Helper()
	for key, value := range map[string]string{
		"KAFKA_BROKERS": "localhost:9092", "KAFKA_TELEGRAM_WEEK_TOPIC": "",
		"POSTGRES_HOST": "db", "POSTGRES_USER": "user", "POSTGRES_PASSWORD": "pass", "POSTGRES_DB": "db",
		"TELEGRAM_BOT_TOKEN": "token", "TELEGRAM_WEEK_CHAT_ID": "-100",
	} {
		t.Setenv(key, value)
	}
}
