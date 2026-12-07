package processor

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/segmentio/kafka-go"

	"github.com/colzphml/mega_games/discord_kafka_telegram_week_sender/internal/config"
	"github.com/colzphml/mega_games/discord_kafka_telegram_week_sender/internal/store"
	"github.com/colzphml/mega_games/discord_kafka_telegram_week_sender/internal/telegram"
	"github.com/colzphml/mega_games/internal/common/pgtest"
	"github.com/colzphml/mega_games/internal/common/schedule"
)

func TestRejectedTelegramSendRechecksAfterIgnoringNewerConfirmation(t *testing.T) {
	pool := pgtest.NewPostgres(t)
	ctx := t.Context()
	db, err := store.New(ctx, pool.Config().ConnString(), zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := db.EnsurePublicationSchema(ctx); err != nil {
		t.Fatal(err)
	}
	pgtest.ApplySchema(t, pool, `INSERT INTO teams (name, short_name, player)
		VALUES ('Bucs', 'TB', 'CPU'), ('Falcons', 'ATL', '@participant') ON CONFLICT DO NOTHING`)

	now := confirmedNow
	original := checkedWeek(now.Add(-time.Second))
	newer := checkedWeek(now)
	pub := store.Publication{ChatID: -100, Confirmed: original}
	if err := db.SaveConfirmation(ctx, pub, now); err != nil {
		t.Fatal(err)
	}
	due, err := db.ListDuePublications(ctx, pub.ChatID, now)
	if err != nil || len(due) != 1 {
		t.Fatalf("due = %v, %v", due, err)
	}
	cfg := config.Config{ConfirmationMaxAge: 5 * time.Minute, ProcessRetryInterval: time.Minute}
	var sends int
	sender := confirmedSenderFunc(func(ctx context.Context, _ string) (int64, error) {
		sends++
		if sends != 1 {
			t.Fatal("sent again using the previously rejected confirmation")
		}
		update := store.Publication{ChatID: pub.ChatID, Confirmed: newer}
		if err := db.SaveConfirmation(ctx, update, now); err != nil {
			t.Fatal(err)
		}
		return 0, telegram.ErrRejected
	})
	var rechecks []kafka.Message
	writer := recheckWriterFunc(func(_ context.Context, messages ...kafka.Message) error {
		rechecks = append(rechecks, messages...)
		return nil
	})
	p := NewConfirmed(cfg, db, nil, writer, sender, zerolog.Nop())
	p.now = func() time.Time { return now }
	if err := p.processPublication(ctx, due[0]); !errors.Is(err, telegram.ErrRejected) {
		t.Fatalf("send error = %v, want explicit rejection", err)
	}

	now = now.Add(cfg.ProcessRetryInterval)
	due, err = db.ListDuePublications(ctx, pub.ChatID, now)
	if err != nil || len(due) != 1 || !due[0].Confirmed.CheckedAt.Equal(original.CheckedAt) {
		t.Fatalf("claim did not preserve the original confirmation: due = %v, error = %v", due, err)
	}
	if err := p.processPublication(ctx, due[0]); err != nil {
		t.Fatal(err)
	}
	if len(rechecks) != 1 {
		t.Fatalf("rechecks = %d, want 1", len(rechecks))
	}
	var recheck schedule.Recheck
	if err := json.Unmarshal(rechecks[0].Value, &recheck); err != nil || !recheck.CheckedAt.Equal(original.CheckedAt) {
		t.Fatalf("recheck = %+v, error = %v", recheck, err)
	}
}

func TestAmbiguousTelegramAttemptsStayClosedAfterRestart(t *testing.T) {
	pool := pgtest.NewPostgres(t)
	ctx := t.Context()
	openStore := func() *store.Store {
		t.Helper()
		db, err := store.New(ctx, pool.Config().ConnString(), zerolog.Nop())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(db.Close)
		return db
	}
	db := openStore()
	if err := db.EnsurePublicationSchema(ctx); err != nil {
		t.Fatal(err)
	}
	pgtest.ApplySchema(t, pool,
		`INSERT INTO teams (name, short_name, player)
		VALUES ('Bucs', 'TB', 'CPU'), ('Falcons', 'ATL', '@participant') ON CONFLICT DO NOTHING`,
		`CREATE FUNCTION refuse_publication_finish() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.status = 'sent' THEN
				RAISE EXCEPTION 'injected result write failure';
			END IF;
			RETURN NEW;
		END;
		$$`,
		`CREATE TRIGGER refuse_publication_finish BEFORE UPDATE ON telegram_week_publications
		FOR EACH ROW EXECUTE FUNCTION refuse_publication_finish()`,
	)
	cfg := config.Config{ConfirmationMaxAge: 5 * time.Minute, ProcessRetryInterval: time.Minute}
	for _, tc := range []struct {
		name      string
		chatID    int64
		id        int64
		telegram  error
		wantError string
	}{
		{name: "lost reply", chatID: -100, telegram: errors.New("connection reset"), wantError: "connection reset"},
		{name: "failed result write", chatID: -200, id: 943, wantError: "injected result write failure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pub := store.Publication{ChatID: tc.chatID, Confirmed: checkedWeek(confirmedNow)}
			if err := db.SaveConfirmation(ctx, pub, confirmedNow); err != nil {
				t.Fatal(err)
			}
			due, err := db.ListDuePublications(ctx, tc.chatID, confirmedNow)
			if err != nil || len(due) != 1 {
				t.Fatalf("due = %v, %v", due, err)
			}
			calls := 0
			sender := confirmedSenderFunc(func(_ context.Context, text string) (int64, error) {
				calls++
				if !strings.Contains(text, `TB\(CPU\) @ [ATL](t.me/participant)`) {
					t.Errorf("team lookup did not reach Telegram: %s", text)
				}
				var status string
				if err := pool.QueryRow(ctx, "SELECT status FROM telegram_week_publications WHERE id=$1", due[0].ID).Scan(&status); err != nil || status != "sending" {
					t.Fatalf("status at Telegram send = %q, %v", status, err)
				}
				return tc.id, tc.telegram
			})
			p := NewConfirmed(cfg, db, nil, nil, sender, zerolog.Nop())
			p.now = func() time.Time { return confirmedNow }
			if err := p.processPublication(ctx, due[0]); err == nil || !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("publish = %v, want %q", err, tc.wantError)
			}

			restarted := openStore()
			pub.Confirmed.SourceID = "later-announcement"
			pub.Confirmed.CheckedAt = confirmedNow.Add(time.Minute)
			if err := restarted.SaveConfirmation(ctx, pub, pub.Confirmed.CheckedAt); err != nil {
				t.Fatal(err)
			}
			due, err = restarted.ListDuePublications(ctx, tc.chatID, confirmedNow.Add(time.Hour))
			if err != nil || len(due) != 0 || calls != 1 {
				t.Fatalf("restart made an uncertain send eligible: due=%v calls=%d err=%v", due, calls, err)
			}
			var status string
			var telegramID *int64
			if err := pool.QueryRow(ctx, `
				SELECT status, telegram_message_id FROM telegram_week_publications WHERE chat_id=$1`,
				tc.chatID).Scan(&status, &telegramID); err != nil || status != "sending" || telegramID != nil {
				t.Fatalf("uncertain row = %q, %v, %v", status, telegramID, err)
			}
		})
	}
}
