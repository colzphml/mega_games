package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/colzphml/mega_games/internal/common/schedule"
	"github.com/colzphml/mega_games/schedule_sync/internal/neon"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

type Job struct {
	ID        int64
	Attempt   int64
	Request   schedule.Request
	KafkaTime time.Time
	Pinned    *schedule.Target
	RecheckOf string
}

// Accept stores the first Discord request or a recheck of a known confirmation.
// A duplicate or a recheck whose coordinates differ leaves the original request intact.
func (s *Store) Accept(ctx context.Context, request schedule.Request, kafkaTime time.Time, current bool) error {
	if request.Recheck != nil {
		recheck := request.Recheck
		target, err := json.Marshal(recheck.Target)
		if err != nil {
			return err
		}
		_, err = s.pool.Exec(ctx, `
			INSERT INTO neon_schedule_requests (source_id, title, stage, week, recheck_of, kafka_time, target, status)
			SELECT prior.source_id, prior.title, prior.stage, prior.week, sent.checked_at, $5, prior.target, 'pending'
			FROM neon_schedule_outbox sent
			JOIN neon_schedule_requests prior ON prior.id = sent.request_id
			WHERE sent.source_id = $1 AND sent.checked_at = $2 AND prior.title = $3 AND prior.target = $4::jsonb
			ON CONFLICT (source_id, recheck_of) DO NOTHING`,
			request.SourceID, timestamp(recheck.CheckedAt), request.Title, target, kafkaTime)
		return err
	}
	status := "pending"
	if !current {
		status = "outdated"
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO neon_schedule_requests (source_id, title, stage, week, recheck_of, kafka_time, status)
		VALUES ($1, $2, $3, $4, '', $5, $6)
		ON CONFLICT (source_id, recheck_of) DO NOTHING`,
		request.SourceID, request.Title, request.Stage, request.Week, kafkaTime, status)
	return err
}

// ClaimRequest reserves a job until the lease expires. Attempt fences writes from an older lease.
func (s *Store) ClaimRequest(ctx context.Context, lease time.Duration) (Job, error) {
	var job Job
	var pinned []byte
	err := s.pool.QueryRow(ctx, `
		WITH due AS (
			SELECT id FROM neon_schedule_requests WHERE status = 'pending' AND next_attempt_at <= NOW()
			ORDER BY next_attempt_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
		)
		UPDATE neon_schedule_requests jobs SET attempt = jobs.attempt + 1,
			next_attempt_at = NOW() + make_interval(secs => $1)
		FROM due WHERE jobs.id = due.id
		RETURNING jobs.id, jobs.attempt, jobs.source_id, jobs.title, jobs.stage, jobs.week, jobs.kafka_time, jobs.target, jobs.recheck_of`,
		lease.Seconds()).Scan(&job.ID, &job.Attempt, &job.Request.SourceID, &job.Request.Title,
		&job.Request.Stage, &job.Request.Week, &job.KafkaTime, &pinned, &job.RecheckOf)
	if err != nil {
		return Job{}, err
	}
	if pinned != nil {
		if err := json.Unmarshal(pinned, &job.Pinned); err != nil {
			return Job{}, fmt.Errorf("decode pinned target: %w", err)
		}
	}
	return job, nil
}

func (s *Store) Pin(ctx context.Context, job Job, target schedule.Target) error {
	encoded, err := json.Marshal(target)
	if err != nil {
		return err
	}
	return owned(s.pool.Exec(ctx, `
		UPDATE neon_schedule_requests SET target = $3::jsonb
		WHERE id = $1 AND attempt = $2 AND status = 'pending' AND target IS NULL`,
		job.ID, job.Attempt, encoded))
}

func (s *Store) RetryRequest(ctx context.Context, job Job, delay time.Duration, reason string) error {
	return owned(s.pool.Exec(ctx, `
		UPDATE neon_schedule_requests SET next_attempt_at = NOW() + make_interval(secs => $3), last_error = $4
		WHERE id = $1 AND attempt = $2 AND status = 'pending'`, job.ID, job.Attempt, delay.Seconds(), reason))
}

func (s *Store) Outdate(ctx context.Context, job Job, reason string) error {
	return owned(s.pool.Exec(ctx, `
		UPDATE neon_schedule_requests SET status = 'outdated', last_error = $3
		WHERE id = $1 AND attempt = $2 AND status = 'pending'`, job.ID, job.Attempt, reason))
}

func (s *Store) SaveSnapshot(ctx context.Context, snapshot neon.Season, checkedAt time.Time) error {
	return saveSnapshot(ctx, s.pool, snapshot, checkedAt)
}

type executor interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func saveSnapshot(ctx context.Context, exec executor, snapshot neon.Season, checkedAt time.Time) error {
	encoded, err := json.Marshal(snapshot)
	if err != nil {
		return err
	}
	_, err = exec.Exec(ctx, `
		INSERT INTO neon_schedule_snapshots (league, season_index, checked_at, schedule)
		VALUES ($1, $2, $3, $4::jsonb)
		ON CONFLICT (league, season_index, checked_at) DO NOTHING`,
		snapshot.League, snapshot.SeasonIndex, checkedAt, encoded)
	return err
}

func (s *Store) Confirm(ctx context.Context, job Job, snapshot neon.Season, event schedule.Confirmed) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := owned(tx.Exec(ctx, `
			UPDATE neon_schedule_requests SET status = 'confirmed', last_error = NULL
			WHERE id = $1 AND attempt = $2 AND status = 'pending'`, job.ID, job.Attempt)); err != nil {
			return err
		}
		if err := saveSnapshot(ctx, tx, snapshot, event.CheckedAt); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO neon_schedule_outbox (request_id, source_id, checked_at, payload)
			VALUES ($1, $2, $3, $4)
			ON CONFLICT (request_id) DO NOTHING`,
			job.ID, event.SourceID, timestamp(event.CheckedAt), payload)
		return err
	})
}

func timestamp(at time.Time) string {
	return at.UTC().Format(time.RFC3339Nano)
}

func owned(tag pgconn.CommandTag, err error) error {
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return errors.New("schedule lease lost")
	}
	return nil
}
