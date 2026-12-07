package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/colzphml/mega_games/internal/common/schedule"
	"github.com/colzphml/mega_games/internal/common/weekmessage"
)

const (
	PublicationPending = "pending"
	PublicationSending = "sending"

	// Fixed-width UTC text preserves the nanoseconds in Kafka confirmation versions.
	confirmationOrderLayout = "2006-01-02T15:04:05.000000000Z"
)

type Publication struct {
	ID            int64
	Revision      int64
	ChatID        int64
	Confirmed     schedule.Confirmed
	Status        string
	NeedsRecheck  bool
	NextAttemptAt time.Time
}

func (s *Store) EnsurePublicationSchema(ctx context.Context) error {
	queries := []string{
		`CREATE TABLE IF NOT EXISTS teams (
			name TEXT PRIMARY KEY,
			short_name TEXT NOT NULL,
			emoji TEXT,
			player TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS telegram_week_publications (
			id BIGSERIAL PRIMARY KEY,
			chat_id BIGINT NOT NULL,
			league TEXT NOT NULL,
			season_index INTEGER NOT NULL,
			stage TEXT NOT NULL,
			week_index INTEGER NOT NULL,
			source_id TEXT NOT NULL,
			checked_at TEXT COLLATE "C" NOT NULL,
			checked_in_future BOOLEAN NOT NULL,
			confirmation JSONB NOT NULL,
			revision BIGINT NOT NULL DEFAULT 1,
			needs_recheck BOOLEAN NOT NULL,
			status TEXT NOT NULL DEFAULT 'pending'
				CHECK (status IN ('pending', 'recheck_requested', 'sending', 'sent')),
			next_attempt_at TIMESTAMPTZ NOT NULL,
			send_started_at TIMESTAMPTZ,
			telegram_message_id BIGINT CHECK (telegram_message_id > 0),
			last_error TEXT,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			UNIQUE (chat_id, league, season_index, stage, week_index),
			CHECK ((status = 'sent') = (telegram_message_id IS NOT NULL))
		)`,
		`CREATE INDEX IF NOT EXISTS telegram_week_publications_due_idx
			ON telegram_week_publications (chat_id, next_attempt_at, id) WHERE status = 'pending'`,
	}
	for _, query := range queries {
		if _, err := s.pool.Exec(ctx, query); err != nil {
			return fmt.Errorf("ensure week publication schema: %w", err)
		}
	}
	return nil
}

// SaveConfirmation keeps the newest eligible version until a send starts.
func (s *Store) SaveConfirmation(ctx context.Context, pub Publication, receivedAt time.Time) error {
	event := pub.Confirmed
	data, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal confirmation: %w", err)
	}
	checkedInFuture := event.CheckedAt.After(receivedAt)
	args := []any{
		pub.ChatID, event.Target.League, event.Target.SeasonIndex, event.Target.Stage, event.Target.WeekIndex,
		event.SourceID, event.CheckedAt.UTC().Format(confirmationOrderLayout), checkedInFuture,
		data, pub.NeedsRecheck || checkedInFuture, receivedAt,
	}
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		inserted, err := tx.Exec(ctx, `
			INSERT INTO telegram_week_publications (
				chat_id, league, season_index, stage, week_index, source_id, checked_at,
				checked_in_future, confirmation, needs_recheck, next_attempt_at
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
			ON CONFLICT (chat_id, league, season_index, stage, week_index) DO NOTHING`, args...)
		if err != nil || inserted.RowsAffected() == 1 {
			return err
		}
		_, err = tx.Exec(ctx, `
			UPDATE telegram_week_publications AS old SET
				source_id = $6,
				checked_at = $7,
				checked_in_future = $8,
				confirmation = $9,
				needs_recheck = $10,
				next_attempt_at = $11,
				status = 'pending',
				revision = old.revision + 1,
				last_error = NULL,
				updated_at = NOW()
			WHERE (chat_id, league, season_index, stage, week_index) = ($1, $2, $3, $4, $5)
				AND old.status IN ('pending', 'recheck_requested')
				AND (
					(old.checked_in_future = $8 AND old.checked_at < $7)
					OR (old.checked_in_future AND NOT $8 AND old.checked_at <> $7)
				)`, args...)
		return err
	})
	if err != nil {
		return fmt.Errorf("save confirmation: %w", err)
	}
	return nil
}

func (s *Store) ListDuePublications(ctx context.Context, chatID int64, now time.Time) ([]Publication, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, revision, confirmation, needs_recheck, next_attempt_at
		FROM telegram_week_publications
		WHERE chat_id=$1 AND status='pending' AND next_attempt_at <= $2
		ORDER BY next_attempt_at, id LIMIT 100`, chatID, now)
	if err != nil {
		return nil, fmt.Errorf("list due week publications: %w", err)
	}
	defer rows.Close()

	var publications []Publication
	for rows.Next() {
		pub := Publication{ChatID: chatID, Status: PublicationPending}
		var payload []byte
		if err := rows.Scan(&pub.ID, &pub.Revision, &payload, &pub.NeedsRecheck, &pub.NextAttemptAt); err != nil {
			return nil, fmt.Errorf("scan week publication: %w", err)
		}
		if err := json.Unmarshal(payload, &pub.Confirmed); err != nil {
			return nil, fmt.Errorf("decode stored confirmation: %w", err)
		}
		publications = append(publications, pub)
	}
	return publications, rows.Err()
}

func (s *Store) PublicationTeams(ctx context.Context, names []string) (map[string]weekmessage.Team, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT name, short_name, player FROM teams WHERE name = ANY($1)`, names)
	if err != nil {
		return nil, fmt.Errorf("lookup publication teams: %w", err)
	}
	defer rows.Close()

	teams := make(map[string]weekmessage.Team)
	for rows.Next() {
		var name string
		var team weekmessage.Team
		if err := rows.Scan(&name, &team.ShortName, &team.Player); err != nil {
			return nil, fmt.Errorf("scan publication team: %w", err)
		}
		teams[name] = team
	}
	return teams, rows.Err()
}

// ClaimPublication records a send before the process calls Telegram.
func (s *Store) ClaimPublication(ctx context.Context, pub Publication) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE telegram_week_publications
		SET status='sending', send_started_at=NOW(), last_error=NULL, updated_at=NOW()
		WHERE id=$1 AND revision=$2 AND next_attempt_at=$3 AND status='pending' AND NOT needs_recheck`,
		pub.ID, pub.Revision, pub.NextAttemptAt,
	)
	if err != nil {
		return false, fmt.Errorf("claim week publication: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

func (s *Store) SavePublished(ctx context.Context, pub Publication, telegramID int64) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE telegram_week_publications
		SET status='sent', telegram_message_id=$3, updated_at=NOW()
		WHERE id=$1 AND revision=$2 AND status='sending'`, pub.ID, pub.Revision, telegramID)
	if err != nil {
		return fmt.Errorf("save Telegram message ID: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("publication %d lost its send claim", pub.ID)
	}
	return nil
}

func (s *Store) RetryPublication(ctx context.Context, pub Publication, retryAt time.Time, reason string) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE telegram_week_publications
		SET status='pending', next_attempt_at=$5, last_error=$6,
			needs_recheck = needs_recheck OR $7, updated_at=NOW()
		WHERE id=$1 AND revision=$2 AND next_attempt_at=$3 AND status=$4`,
		pub.ID, pub.Revision, pub.NextAttemptAt, pub.Status, retryAt, reason, pub.NeedsRecheck)
	if err != nil {
		return fmt.Errorf("schedule publication retry: %w", err)
	}
	return nil
}

func (s *Store) NoteUncertainPublication(ctx context.Context, pub Publication, reason string) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE telegram_week_publications SET last_error=$3, updated_at=NOW()
		WHERE id=$1 AND revision=$2 AND status='sending'`, pub.ID, pub.Revision, reason)
	if err != nil {
		return fmt.Errorf("record uncertain send: %w", err)
	}
	return nil
}

// PublishRecheck serializes requests for one confirmation version.
// Kafka can redeliver after an acknowledgement is lost. The receiver deduplicates by source and checked_at.
func (s *Store) PublishRecheck(ctx context.Context, pub Publication, send func(context.Context) error) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			UPDATE telegram_week_publications
			SET status='recheck_requested', needs_recheck=TRUE, last_error=NULL, updated_at=NOW()
			WHERE id=$1 AND revision=$2 AND next_attempt_at=$3 AND status='pending'`,
			pub.ID, pub.Revision, pub.NextAttemptAt)
		if err != nil {
			return fmt.Errorf("reserve schedule recheck: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return nil
		}
		return send(ctx)
	})
}
