package runner

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/colzphml/mega_games/internal/common/schedule"
	"github.com/colzphml/mega_games/schedule_sync/internal/neon"
	"github.com/colzphml/mega_games/schedule_sync/internal/store"
	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog"
	"github.com/segmentio/kafka-go"
)

const (
	operationTimeout = 10 * time.Second
	checkTimeout     = 90 * time.Second
	leaseDuration    = 2 * time.Minute
)

var errNothingDue = errors.New("no schedule work due")

type Source interface {
	Metadata(context.Context) (neon.Metadata, error)
	Season(context.Context, int) (neon.Season, error)
	Week(context.Context, schedule.Target) ([]schedule.Game, error)
}

type Writer interface {
	WriteMessages(context.Context, ...kafka.Message) error
}

type Runner struct {
	store         *store.Store
	source        Source
	reader        Reader
	writer        Writer
	syncInterval  time.Duration
	retryInterval time.Duration
	log           zerolog.Logger
	requests      chan struct{}
	outbox        chan struct{}
}

func New(database *store.Store, source Source, reader Reader, writer Writer, syncInterval, retryInterval time.Duration, log zerolog.Logger) *Runner {
	return &Runner{
		store: database, source: source, reader: reader, writer: writer,
		syncInterval: syncInterval, retryInterval: retryInterval, log: log,
		requests: make(chan struct{}, 1), outbox: make(chan struct{}, 1),
	}
}

func (r *Runner) Run(ctx context.Context) {
	var workers sync.WaitGroup
	workers.Go(func() { consume(ctx, r.reader, r.accept, r.retryInterval, r.log) })
	workers.Go(func() { r.poll(ctx, r.requests, r.processRequest, "process schedule request") })
	workers.Go(func() { r.poll(ctx, r.outbox, r.publish, "publish schedule confirmation") })
	workers.Go(func() { r.refreshLoop(ctx) })
	workers.Wait()
}

func (r *Runner) poll(ctx context.Context, wake <-chan struct{}, work func(context.Context) error, description string) {
	for ctx.Err() == nil {
		if err := work(ctx); err == nil {
			continue
		} else if !errors.Is(err, errNothingDue) && ctx.Err() == nil {
			r.log.Warn().Err(err).Msg(description)
		}
		timer := time.NewTimer(r.retryInterval)
		select {
		case <-ctx.Done():
		case <-wake:
		case <-timer.C:
		}
		timer.Stop()
	}
}

func (r *Runner) accept(ctx context.Context, message kafka.Message) error {
	request, err := schedule.DecodeRequest(message.Key, message.Value)
	if err != nil {
		r.log.Warn().Err(err).Int("partition", message.Partition).Int64("offset", message.Offset).
			Msg("discard invalid schedule request")
		return nil
	}
	storeCtx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	if err := r.store.Accept(storeCtx, request, message.Time, isCurrentSource(request.SourceID, message.Time, time.Now())); err != nil {
		return err
	}
	notify(r.requests)
	return nil
}

func notify(wake chan<- struct{}) {
	select {
	case wake <- struct{}{}:
	default:
	}
}

func (r *Runner) processRequest(ctx context.Context) error {
	claimCtx, cancelClaim := context.WithTimeout(ctx, operationTimeout)
	job, err := r.store.ClaimRequest(claimCtx, leaseDuration)
	cancelClaim()
	if errors.Is(err, pgx.ErrNoRows) {
		return errNothingDue
	}
	if err != nil {
		return err
	}

	checkCtx, cancelCheck := context.WithTimeout(ctx, checkTimeout)
	season, event, state, checkErr := r.verify(checkCtx, job)
	cancelCheck()
	if ctx.Err() != nil {
		return ctx.Err()
	}

	log := r.log.With().Str("source_id", job.Request.SourceID).
		Str("league", event.Target.League).Int("season_index", event.Target.SeasonIndex).
		Str("stage", event.Target.Stage).Int("week_index", event.Target.WeekIndex).
		Int64("attempt", job.Attempt).Logger()
	storeCtx, cancelStore := context.WithTimeout(ctx, operationTimeout)
	defer cancelStore()
	switch state {
	case outdated:
		log.Info().Err(checkErr).Msg("skip outdated schedule request")
		return r.store.Outdate(storeCtx, job, checkErr.Error())
	case ready:
		if err := r.store.Confirm(storeCtx, job, season, event); err != nil {
			return fmt.Errorf("store schedule confirmation: %w", err)
		}
		log.Info().Int("games", len(event.Games)).Time("checked_at", event.CheckedAt).Msg("schedule confirmed")
		notify(r.outbox)
		return nil
	default:
		log.Warn().Err(checkErr).Msg("schedule verification waits for retry")
		return r.store.RetryRequest(storeCtx, job, r.retryInterval, checkErr.Error())
	}
}

func (r *Runner) publish(ctx context.Context) error {
	claimCtx, cancelClaim := context.WithTimeout(ctx, operationTimeout)
	delivery, err := r.store.ClaimDelivery(claimCtx, leaseDuration)
	cancelClaim()
	if errors.Is(err, pgx.ErrNoRows) {
		return errNothingDue
	}
	if err != nil {
		return err
	}

	writeCtx, cancelWrite := context.WithTimeout(ctx, operationTimeout)
	err = r.writer.WriteMessages(writeCtx, kafka.Message{Key: []byte(delivery.SourceID), Value: delivery.Payload})
	cancelWrite()
	storeCtx, cancelStore := context.WithTimeout(ctx, operationTimeout)
	defer cancelStore()
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return errors.Join(fmt.Errorf("write confirmation for source %s: %w", delivery.SourceID, err),
			r.store.RetryDelivery(storeCtx, delivery, r.retryInterval))
	}
	return r.store.MarkDelivered(storeCtx, delivery)
}

func (r *Runner) refreshLoop(ctx context.Context) {
	for ctx.Err() == nil {
		delay := r.syncInterval
		if err := r.refresh(ctx); err != nil {
			if ctx.Err() == nil {
				r.log.Warn().Err(err).Msg("refresh season schedule")
			}
			delay = r.retryInterval
		}
		sleep(ctx, delay)
	}
}

func (r *Runner) refresh(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, checkTimeout)
	defer cancel()
	metadata, err := r.source.Metadata(ctx)
	if err != nil {
		return err
	}
	season, err := r.source.Season(ctx, metadata.SeasonIndex)
	if err != nil {
		return err
	}
	if season.League != metadata.League || season.SeasonIndex != metadata.SeasonIndex {
		return errors.New("season snapshot differs from league metadata")
	}
	if target, err := metadata.Target(); err == nil && season.GamesFor(target) == nil {
		return fmt.Errorf("season snapshot misses active %s week index %d", target.Stage, target.WeekIndex)
	}
	if err := r.store.SaveSnapshot(ctx, season, time.Now().UTC()); err != nil {
		return fmt.Errorf("store season snapshot: %w", err)
	}
	r.log.Info().Str("league", season.League).Int("season_index", season.SeasonIndex).
		Int("weeks", len(season.Weeks)).Msg("season snapshot stored")
	return nil
}
