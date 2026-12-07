package processor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/rs/zerolog"
	kafka "github.com/segmentio/kafka-go"

	"github.com/colzphml/mega_games/discord_kafka_telegram_week_sender/internal/config"
	"github.com/colzphml/mega_games/discord_kafka_telegram_week_sender/internal/store"
	"github.com/colzphml/mega_games/discord_kafka_telegram_week_sender/internal/telegram"
	"github.com/colzphml/mega_games/internal/common/retry"
	"github.com/colzphml/mega_games/internal/common/schedule"
	"github.com/colzphml/mega_games/internal/common/weekmessage"
)

type confirmationReader interface {
	FetchMessage(context.Context) (kafka.Message, error)
	CommitMessages(context.Context, ...kafka.Message) error
}

type recheckWriter interface {
	WriteMessages(context.Context, ...kafka.Message) error
}

type confirmedWeekSender interface {
	SendConfirmedWeekMessage(context.Context, string) (int64, error)
}

type publicationStore interface {
	SaveConfirmation(context.Context, store.Publication, time.Time) error
	ListDuePublications(context.Context, int64, time.Time) ([]store.Publication, error)
	PublicationTeams(context.Context, []string) (map[string]weekmessage.Team, error)
	ClaimPublication(context.Context, store.Publication) (bool, error)
	SavePublished(context.Context, store.Publication, int64) error
	RetryPublication(context.Context, store.Publication, time.Time, string) error
	NoteUncertainPublication(context.Context, store.Publication, string) error
	PublishRecheck(context.Context, store.Publication, func(context.Context) error) error
}

type ConfirmedProcessor struct {
	cfg      config.Config
	db       publicationStore
	reader   confirmationReader
	rechecks recheckWriter
	sender   confirmedWeekSender
	log      zerolog.Logger
	now      func() time.Time
}

func NewConfirmed(cfg config.Config, db publicationStore, reader confirmationReader, rechecks recheckWriter, sender confirmedWeekSender, log zerolog.Logger) *ConfirmedProcessor {
	return &ConfirmedProcessor{
		cfg: cfg, db: db, reader: reader, rechecks: rechecks, sender: sender, log: log, now: time.Now,
	}
}

func (p *ConfirmedProcessor) Run(ctx context.Context) error {
	chatID, err := strconv.ParseInt(p.cfg.TelegramChatID, 10, 64)
	if err != nil {
		return fmt.Errorf("parse publication chat ID: %w", err)
	}
	if p.cfg.ConfirmationMaxAge <= 0 || p.cfg.ProcessRetryInterval <= 0 {
		return fmt.Errorf("confirmation freshness and retry interval must be positive")
	}

	workerCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	wake := make(chan struct{}, 1)
	go func() {
		defer close(done)
		p.runPending(workerCtx, chatID, wake)
	}()
	defer func() {
		cancel()
		<-done
	}()
	return p.consume(ctx, chatID, wake)
}

func (p *ConfirmedProcessor) consume(ctx context.Context, chatID int64, wake chan<- struct{}) error {
	for {
		msg, err := p.reader.FetchMessage(ctx)
		if errors.Is(err, context.Canceled) || ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return fmt.Errorf("fetch confirmation: %w", err)
		}

		confirmed, err := schedule.DecodeConfirmed(msg.Key, msg.Value)
		if err == nil {
			now := p.now()
			pub := store.Publication{ChatID: chatID, Confirmed: confirmed, NeedsRecheck: !p.fresh(confirmed, now)}
			if !p.retryConfirmationOperation(ctx, msg, "store confirmation before committing offset", func(attemptCtx context.Context) error {
				return p.db.SaveConfirmation(attemptCtx, pub, now)
			}) {
				return nil
			}
			select {
			case wake <- struct{}{}:
			default:
			}
		} else {
			p.log.Warn().Err(err).Int("partition", msg.Partition).Int64("offset", msg.Offset).Msg("discard invalid confirmation")
		}
		if !p.retryConfirmationOperation(ctx, msg, "commit confirmation offset", func(attemptCtx context.Context) error {
			return p.reader.CommitMessages(attemptCtx, msg)
		}) {
			return nil
		}
	}
}

func (p *ConfirmedProcessor) retryConfirmationOperation(ctx context.Context, msg kafka.Message, description string, operation func(context.Context) error) bool {
	maxDelay := min(p.cfg.ProcessRetryInterval, 30*time.Second)
	delay := min(maxDelay, time.Second)
	for ctx.Err() == nil {
		attemptCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := operation(attemptCtx)
		cancel()
		if err == nil {
			return true
		}
		if ctx.Err() != nil {
			break
		}
		p.log.Warn().Err(err).Int("partition", msg.Partition).Int64("offset", msg.Offset).Msg(description)
		if !retry.Sleep(ctx, delay) {
			break
		}
		delay = min(2*delay, maxDelay)
	}
	return false
}

func (p *ConfirmedProcessor) runPending(ctx context.Context, chatID int64, wake <-chan struct{}) {
	ticker := time.NewTicker(p.cfg.ProcessRetryInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		pending, err := p.db.ListDuePublications(ctx, chatID, p.now())
		if err != nil {
			p.log.Error().Err(err).Msg("list pending week publications")
		}
		for _, pub := range pending {
			if ctx.Err() != nil {
				return
			}
			if err := p.processPublication(ctx, pub); err != nil {
				p.log.Error().Err(err).Int64("publication_id", pub.ID).
					Str("source_id", pub.Confirmed.SourceID).Msg("process confirmed week publication")
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-wake:
		}
	}
}

func (p *ConfirmedProcessor) fresh(confirmed schedule.Confirmed, now time.Time) bool {
	age := now.Sub(confirmed.CheckedAt)
	return age >= 0 && age < p.cfg.ConfirmationMaxAge
}

func (p *ConfirmedProcessor) processPublication(ctx context.Context, pub store.Publication) error {
	pub.Status = store.PublicationPending
	if pub.NeedsRecheck || !p.fresh(pub.Confirmed, p.now()) {
		return p.requestRecheck(ctx, pub)
	}

	games := make([]weekmessage.Game, 0, len(pub.Confirmed.Games))
	names := make([]string, 0, 2*len(pub.Confirmed.Games))
	for _, game := range pub.Confirmed.Games {
		games = append(games, weekmessage.Game{Away: game.Away, Home: game.Home})
		names = append(names, game.Away, game.Home)
	}
	var teams map[string]weekmessage.Team
	if len(names) != 0 {
		loaded, err := p.db.PublicationTeams(ctx, names)
		if err != nil {
			return p.retry(ctx, pub, err)
		}
		teams = loaded
	}

	now := p.now()
	if !p.fresh(pub.Confirmed, now) {
		return p.requestRecheck(ctx, pub)
	}
	text, err := weekmessage.Render(pub.Confirmed.Title, "", teams, games, now.Add(p.cfg.AnnounceDeadline))
	if err != nil {
		return p.retry(ctx, pub, err)
	}
	claimed, err := p.db.ClaimPublication(ctx, pub)
	if err != nil || !claimed {
		return err
	}
	pub.Status = store.PublicationSending
	if !p.fresh(pub.Confirmed, p.now()) {
		// Release the claim before Kafka I/O because Telegram has not been called.
		pub.NeedsRecheck = true
		if err := p.db.RetryPublication(ctx, pub, pub.NextAttemptAt, "confirmation expired before send"); err != nil {
			return err
		}
		pub.Status = store.PublicationPending
		return p.requestRecheck(ctx, pub)
	}
	return p.send(ctx, pub, text)
}

func (p *ConfirmedProcessor) send(ctx context.Context, pub store.Publication, text string) error {
	id, err := p.sender.SendConfirmedWeekMessage(ctx, text)
	// Save the attempt result even if the process started to shut down.
	finalizeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if errors.Is(err, telegram.ErrRejected) {
		// A newer confirmation can arrive while a send claim blocks updates.
		pub.NeedsRecheck = true
		return p.retry(finalizeCtx, pub, err)
	}
	if err == nil && id <= 0 {
		err = fmt.Errorf("Telegram returned no message ID")
	}
	if err != nil {
		return errors.Join(err, p.db.NoteUncertainPublication(finalizeCtx, pub, err.Error()))
	}
	if err := p.db.SavePublished(finalizeCtx, pub, id); err != nil {
		return fmt.Errorf("Telegram accepted message %d but the result write failed: %w", id, err)
	}
	p.log.Info().Int64("telegram_message_id", id).Int64("publication_id", pub.ID).Msg("confirmed week sent")
	return nil
}

func (p *ConfirmedProcessor) requestRecheck(ctx context.Context, pub store.Publication) error {
	pub.NeedsRecheck = true
	data, err := json.Marshal(pub.Confirmed.Recheck())
	if err != nil {
		return p.retry(ctx, pub, err)
	}
	recheckCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	err = p.db.PublishRecheck(recheckCtx, pub, func(writeCtx context.Context) error {
		return p.rechecks.WriteMessages(writeCtx, kafka.Message{Key: []byte(pub.Confirmed.SourceID), Value: data})
	})
	if err != nil {
		retryCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return p.retry(retryCtx, pub, fmt.Errorf("publish schedule recheck: %w", err))
	}
	return nil
}

func (p *ConfirmedProcessor) retry(ctx context.Context, pub store.Publication, err error) error {
	return errors.Join(err, p.db.RetryPublication(ctx, pub, p.now().Add(p.cfg.ProcessRetryInterval), err.Error()))
}
