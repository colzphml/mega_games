package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

func (s *Store) EnsureSchema(ctx context.Context) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// Serialize schema creation when more than one replica starts.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(638)`); err != nil {
			return fmt.Errorf("lock schedule schema: %w", err)
		}
		for _, statement := range schema {
			if _, err := tx.Exec(ctx, statement); err != nil {
				return fmt.Errorf("ensure schedule schema: %w", err)
			}
		}
		return nil
	})
}

var schema = []string{
	`CREATE TABLE IF NOT EXISTS neon_schedule_snapshots (
		id BIGSERIAL PRIMARY KEY,
		league TEXT NOT NULL,
		season_index INT NOT NULL,
		checked_at TIMESTAMPTZ NOT NULL,
		schedule JSONB NOT NULL,
		UNIQUE (league, season_index, checked_at)
	)`,
	`CREATE TABLE IF NOT EXISTS neon_schedule_requests (
		id BIGSERIAL PRIMARY KEY,
		source_id TEXT NOT NULL,
		title TEXT NOT NULL,
		stage TEXT NOT NULL,
		week INT NOT NULL,
		recheck_of TEXT NOT NULL,
		kafka_time TIMESTAMPTZ NOT NULL,
		target JSONB,
		status TEXT NOT NULL,
		attempt BIGINT NOT NULL DEFAULT 0,
		next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		last_error TEXT,
		UNIQUE (source_id, recheck_of)
	)`,
	`CREATE INDEX IF NOT EXISTS neon_schedule_requests_due_idx
		ON neon_schedule_requests (next_attempt_at, id) WHERE status = 'pending'`,
	`CREATE TABLE IF NOT EXISTS neon_schedule_outbox (
		request_id BIGINT PRIMARY KEY REFERENCES neon_schedule_requests (id),
		source_id TEXT NOT NULL,
		checked_at TEXT NOT NULL,
		payload BYTEA NOT NULL,
		attempt BIGINT NOT NULL DEFAULT 0,
		next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		sent_at TIMESTAMPTZ,
		UNIQUE (source_id, checked_at)
	)`,
	`CREATE INDEX IF NOT EXISTS neon_schedule_outbox_due_idx
		ON neon_schedule_outbox (next_attempt_at, request_id) WHERE sent_at IS NULL`,
	// The legacy formatter is optional. Its status and manual schedule tables are still used by admin-panel.
	`CREATE TABLE IF NOT EXISTS week_message_status (
		message_id TEXT PRIMARY KEY,
		status TEXT NOT NULL,
		attempts INTEGER NOT NULL DEFAULT 0,
		payload JSONB NOT NULL,
		last_error TEXT,
		created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		last_attempt_at TIMESTAMPTZ
	)`,
	`CREATE INDEX IF NOT EXISTS week_message_status_status_idx ON week_message_status (status, created_at)`,
	`CREATE TABLE IF NOT EXISTS week_message_failed (
		id BIGSERIAL PRIMARY KEY,
		message_id TEXT NOT NULL,
		attempts INTEGER NOT NULL,
		payload JSONB,
		last_error TEXT,
		first_seen_at TIMESTAMPTZ,
		last_attempt_at TIMESTAMPTZ,
		failed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		details JSONB
	)`,
	`CREATE INDEX IF NOT EXISTS week_message_failed_message_id_idx ON week_message_failed (message_id)`,
	`CREATE TABLE IF NOT EXISTS schedule_games (
		id BIGSERIAL PRIMARY KEY,
		season_index INT NOT NULL,
		stage BOOLEAN NOT NULL,
		week_index INT NOT NULL,
		home_team TEXT NOT NULL,
		away_team TEXT NOT NULL,
		created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	)`,
	`CREATE INDEX IF NOT EXISTS schedule_games_lookup_idx ON schedule_games (season_index, stage, week_index)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS schedule_games_unique_idx
		ON schedule_games (season_index, stage, week_index, home_team, away_team)`,
}
