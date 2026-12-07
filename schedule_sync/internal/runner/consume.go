package runner

import (
	"context"
	"strconv"
	"time"

	"github.com/rs/zerolog"
	"github.com/segmentio/kafka-go"
)

const sourceMaxAge = 24 * time.Hour

func isCurrentSource(sourceID string, kafkaTime, now time.Time) bool {
	created := kafkaTime
	if snowflake, err := strconv.ParseUint(sourceID, 10, 64); err == nil {
		// Discord snowflakes encode milliseconds since January 1, 2015.
		created = time.UnixMilli(int64(snowflake>>22) + 1420070400000)
	}
	age := now.Sub(created)
	return age >= 0 && age <= sourceMaxAge
}

type Reader interface {
	FetchMessage(context.Context) (kafka.Message, error)
	CommitMessages(context.Context, ...kafka.Message) error
}

func consume(ctx context.Context, reader Reader, accept func(context.Context, kafka.Message) error, retry time.Duration, log zerolog.Logger) {
	for ctx.Err() == nil {
		message, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() == nil {
				log.Warn().Err(err).Msg("fetch schedule request")
			}
			sleep(ctx, retry)
			continue
		}
		for ctx.Err() == nil {
			if err := accept(ctx, message); err == nil {
				break
			} else if ctx.Err() == nil {
				log.Warn().Err(err).Int("partition", message.Partition).Int64("offset", message.Offset).
					Msg("store schedule request before committing offset")
			}
			sleep(ctx, retry)
		}
		for ctx.Err() == nil {
			commitCtx, cancel := context.WithTimeout(ctx, operationTimeout)
			err := reader.CommitMessages(commitCtx, message)
			cancel()
			if err == nil {
				break
			}
			if ctx.Err() == nil {
				log.Warn().Err(err).Int("partition", message.Partition).Int64("offset", message.Offset).
					Msg("commit stored schedule request offset")
			}
			sleep(ctx, retry)
		}
	}
}

func sleep(ctx context.Context, delay time.Duration) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
