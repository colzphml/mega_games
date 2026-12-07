package store

import (
	"context"
	"time"
)

type Delivery struct {
	RequestID int64
	Attempt   int64
	SourceID  string
	Payload   []byte
}

func (s *Store) ClaimDelivery(ctx context.Context, lease time.Duration) (Delivery, error) {
	var delivery Delivery
	err := s.pool.QueryRow(ctx, `
		WITH due AS (
			SELECT request_id FROM neon_schedule_outbox WHERE sent_at IS NULL AND next_attempt_at <= NOW()
			ORDER BY next_attempt_at, request_id LIMIT 1 FOR UPDATE SKIP LOCKED
		)
		UPDATE neon_schedule_outbox outgoing SET attempt = outgoing.attempt + 1,
			next_attempt_at = NOW() + make_interval(secs => $1)
		FROM due WHERE outgoing.request_id = due.request_id
		RETURNING outgoing.request_id, outgoing.attempt, outgoing.source_id, outgoing.payload`, lease.Seconds()).
		Scan(&delivery.RequestID, &delivery.Attempt, &delivery.SourceID, &delivery.Payload)
	return delivery, err
}

func (s *Store) MarkDelivered(ctx context.Context, delivery Delivery) error {
	return owned(s.pool.Exec(ctx, `
		UPDATE neon_schedule_outbox SET sent_at = NOW()
		WHERE request_id = $1 AND attempt = $2 AND sent_at IS NULL`, delivery.RequestID, delivery.Attempt))
}

func (s *Store) RetryDelivery(ctx context.Context, delivery Delivery, delay time.Duration) error {
	return owned(s.pool.Exec(ctx, `
		UPDATE neon_schedule_outbox SET next_attempt_at = NOW() + make_interval(secs => $3)
		WHERE request_id = $1 AND attempt = $2 AND sent_at IS NULL`, delivery.RequestID, delivery.Attempt, delay.Seconds()))
}
