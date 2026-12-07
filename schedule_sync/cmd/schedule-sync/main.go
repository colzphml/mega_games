package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/colzphml/mega_games/internal/common/health"
	"github.com/colzphml/mega_games/schedule_sync/internal/config"
	"github.com/colzphml/mega_games/schedule_sync/internal/neon"
	"github.com/colzphml/mega_games/schedule_sync/internal/runner"
	"github.com/colzphml/mega_games/schedule_sync/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
	"github.com/segmentio/kafka-go"
)

var (
	buildVersion = "dev"
	buildCommit  = "unknown"
	buildDate    = "unknown"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	log := zerolog.New(os.Stdout).With().Timestamp().Str("service", "schedule-sync").Logger()
	log.Info().Str("version", buildVersion).Str("commit", buildCommit).Str("build_date", buildDate).Msg("build info")
	if err := run(ctx, log); err != nil && ctx.Err() == nil {
		log.Fatal().Err(err).Msg("schedule sync stopped")
	}
}

func run(ctx context.Context, log zerolog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	client, err := neon.NewClient(cfg.NeonBaseURL, cfg.League, &http.Client{Timeout: 10 * time.Second})
	if err != nil {
		return err
	}
	poolConfig, err := pgxpool.ParseConfig(cfg.PostgresDSN())
	if err != nil {
		return err
	}
	poolConfig.ConnConfig.ConnectTimeout = cfg.PostgresTimeout
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := health.WaitFor(ctx, "postgres", cfg.PostgresMaxAttempts, cfg.PostgresRetryDelay, log, pool.Ping); err != nil {
		return err
	}
	database := store.New(pool)
	schemaCtx, cancelSchema := context.WithTimeout(ctx, 30*time.Second)
	err = database.EnsureSchema(schemaCtx)
	cancelSchema()
	if err != nil {
		return err
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     cfg.Brokers,
		Topic:       cfg.InputTopic,
		GroupID:     cfg.Group,
		Dialer:      &kafka.Dialer{ClientID: "schedule-sync", Timeout: cfg.ReadTimeout},
		MinBytes:    1,
		MaxBytes:    10e6,
		MaxWait:     cfg.ReadTimeout,
		StartOffset: kafka.FirstOffset,
	})
	defer reader.Close()

	brokers := kafka.TCP(cfg.Brokers...)
	transport := &kafka.Transport{ClientID: "schedule-sync"}
	defer transport.CloseIdleConnections()
	writer := &kafka.Writer{
		Addr:         brokers,
		Topic:        cfg.ConfirmedTopic,
		Balancer:     &kafka.Hash{},
		BatchTimeout: 10 * time.Millisecond,
		WriteTimeout: cfg.WriteTimeout,
		ReadTimeout:  cfg.ReadTimeout,
		RequiredAcks: kafka.RequireAll,
		MaxAttempts:  1,
		Transport:    transport,
	}
	defer writer.Close()

	healthServer := health.NewServer(cfg.HealthAddr, log)
	healthServer.AddLiveness("postgres", pool.Ping)
	broker := &kafka.Client{Addr: brokers, Transport: transport}
	healthServer.AddLiveness("kafka", kafkaCheck(broker, cfg.InputTopic, cfg.ConfirmedTopic))
	healthServer.AddReadiness("neonsportz", func(ctx context.Context) error {
		_, err := client.Metadata(ctx)
		return err
	})
	healthServer.Start(ctx)

	log.Info().Str("group", cfg.Group).Str("input_topic", cfg.InputTopic).
		Str("confirmed_topic", cfg.ConfirmedTopic).Str("league", cfg.League).Msg("schedule sync started")
	runner.New(database, client, reader, writer, cfg.SyncInterval, cfg.RetryInterval, log).Run(ctx)
	return nil
}

func kafkaCheck(client *kafka.Client, topics ...string) health.Check {
	return func(ctx context.Context) error {
		response, err := client.Metadata(ctx, &kafka.MetadataRequest{Topics: topics})
		if err != nil {
			return err
		}
		for _, required := range topics {
			found := false
			for _, topic := range response.Topics {
				if topic.Name != required {
					continue
				}
				if topic.Error != nil {
					return fmt.Errorf("topic %s: %w", required, topic.Error)
				}
				found = len(topic.Partitions) > 0
				break
			}
			if !found {
				return fmt.Errorf("missing Kafka partitions for %s", required)
			}
		}
		return nil
	}
}
