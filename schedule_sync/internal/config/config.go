package config

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"time"

	env "github.com/colzphml/mega_games/internal/common/config"
)

type Config struct {
	Brokers             []string
	InputTopic          string
	ConfirmedTopic      string
	Group               string
	ReadTimeout         time.Duration
	WriteTimeout        time.Duration
	PostgresHost        string
	PostgresPort        int
	PostgresUser        string
	PostgresPassword    string
	PostgresDB          string
	PostgresSSLMode     string
	PostgresTimeout     time.Duration
	PostgresRetryDelay  time.Duration
	PostgresMaxAttempts int
	HealthAddr          string
	NeonBaseURL         string
	League              string
	SyncInterval        time.Duration
	RetryInterval       time.Duration
}

func Load() (Config, error) {
	cfg := Config{
		Brokers:         env.List(env.Optional("KAFKA_BROKERS", "")),
		Group:           env.Optional("KAFKA_WEEK_CONSUMER_GROUP", "discord-kafka-week-formatter"),
		PostgresSSLMode: env.Optional("POSTGRES_SSLMODE", "disable"),
		HealthAddr:      env.Optional("HEALTH_ADDR", ":8080"),
		NeonBaseURL:     env.Optional("NEON_BASE_URL", "https://neonsportz.com"),
		League:          env.Optional("NEON_LEAGUE", "MEGA"),
	}
	if len(cfg.Brokers) == 0 {
		return Config{}, fmt.Errorf("KAFKA_BROKERS must contain at least one broker")
	}
	for _, setting := range []struct {
		key   string
		value *string
	}{
		{"KAFKA_WEEK_TOPIC", &cfg.InputTopic},
		{"KAFKA_SCHEDULE_CONFIRMED_TOPIC", &cfg.ConfirmedTopic},
		{"POSTGRES_HOST", &cfg.PostgresHost},
		{"POSTGRES_USER", &cfg.PostgresUser},
		{"POSTGRES_PASSWORD", &cfg.PostgresPassword},
		{"POSTGRES_DB", &cfg.PostgresDB},
	} {
		value, err := env.Required(setting.key)
		if err != nil {
			return Config{}, err
		}
		*setting.value = value
	}
	if cfg.InputTopic == cfg.ConfirmedTopic {
		return Config{}, fmt.Errorf("KAFKA_SCHEDULE_CONFIRMED_TOPIC must differ from KAFKA_WEEK_TOPIC")
	}
	for _, setting := range []struct {
		key      string
		fallback time.Duration
		value    *time.Duration
	}{
		{"KAFKA_READ_TIMEOUT", 10 * time.Second, &cfg.ReadTimeout},
		{"KAFKA_WRITE_TIMEOUT", 5 * time.Second, &cfg.WriteTimeout},
		{"POSTGRES_CONNECT_TIMEOUT", 5 * time.Second, &cfg.PostgresTimeout},
		{"POSTGRES_CONNECT_RETRY_DELAY", 2 * time.Second, &cfg.PostgresRetryDelay},
		{"SCHEDULE_SYNC_INTERVAL", 24 * time.Hour, &cfg.SyncInterval},
		{"SCHEDULE_RETRY_INTERVAL", 30 * time.Second, &cfg.RetryInterval},
	} {
		value, err := env.Duration(setting.key, setting.fallback)
		if err != nil {
			return Config{}, err
		}
		if value <= 0 {
			return Config{}, fmt.Errorf("%s must be positive", setting.key)
		}
		*setting.value = value
	}
	var err error
	if cfg.PostgresPort, err = env.PositiveInt("POSTGRES_PORT", 5432); err != nil {
		return Config{}, err
	}
	if cfg.PostgresMaxAttempts, err = env.PositiveInt("POSTGRES_CONNECT_MAX_ATTEMPTS", 30); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c Config) PostgresDSN() string {
	dsn := url.URL{
		Scheme: "postgres",
		Host:   net.JoinHostPort(c.PostgresHost, strconv.Itoa(c.PostgresPort)),
		Path:   "/" + c.PostgresDB,
		User:   url.UserPassword(c.PostgresUser, c.PostgresPassword),
	}
	dsn.RawQuery = url.Values{"sslmode": {c.PostgresSSLMode}}.Encode()
	return dsn.String()
}
