package processor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	kafka "github.com/segmentio/kafka-go"

	"github.com/colzphml/mega_games/discord_kafka_telegram_week_sender/internal/config"
	"github.com/colzphml/mega_games/discord_kafka_telegram_week_sender/internal/store"
	"github.com/colzphml/mega_games/discord_kafka_telegram_week_sender/internal/telegram"
	"github.com/colzphml/mega_games/internal/common/schedule"
	"github.com/colzphml/mega_games/internal/common/weekmessage"
)

var confirmedNow = time.Date(2026, 12, 7, 18, 30, 0, 0, time.UTC)

func checkedWeek(checkedAt time.Time) schedule.Confirmed {
	return schedule.Confirmed{
		Version: 1, Type: "schedule.confirmed", SourceID: "discord-1",
		Title:     "MEGA moved to [Round 2]",
		Target:    schedule.Target{League: "MEGA", SeasonIndex: 0, Stage: "regular", WeekIndex: 1},
		CheckedAt: checkedAt,
		Games:     []schedule.Game{{GameID: 2, Away: "Bucs", Home: "Falcons"}},
	}
}

func TestExpiredOrFutureConfirmationRequestsRecheckBeforeLoadingTeams(t *testing.T) {
	for name, checkedAt := range map[string]time.Time{
		"expired": confirmedNow.Add(-5 * time.Minute),
		"future":  confirmedNow.Add(time.Second),
	} {
		t.Run(name, func(t *testing.T) {
			db := &publicationStub{}
			var outgoing []kafka.Message
			p := newPublisherTest(db, func(_ context.Context, messages ...kafka.Message) error {
				outgoing = append(outgoing, messages...)
				return nil
			}, func(context.Context, string) (int64, error) {
				t.Fatal("sent stale confirmation")
				return 0, nil
			})
			p.reader = &readerStub{event: confirmationMessage(t, checkedWeek(checkedAt))}
			if err := p.consume(t.Context(), -100, make(chan struct{}, 1)); err != nil {
				t.Fatal(err)
			}
			// A time in the future at receipt must stay ineligible after the clock catches up.
			p.now = func() time.Time { return confirmedNow.Add(2 * time.Second) }
			if err := p.processPublication(t.Context(), db.saved); err != nil {
				t.Fatal(err)
			}
			if db.teamLookups != 0 || len(outgoing) != 1 {
				t.Fatalf("got %d team lookups and %d rechecks, want 0 and 1", db.teamLookups, len(outgoing))
			}
			var req schedule.Recheck
			if err := json.Unmarshal(outgoing[0].Value, &req); err != nil {
				t.Fatal(err)
			}
			if string(outgoing[0].Key) != "discord-1" || req.SourceID != "discord-1" ||
				req.Target.SeasonIndex != 0 || req.Target.WeekIndex != 1 || req.Type != "schedule.recheck" ||
				req.Title != "MEGA moved to [Round 2]" || !req.CheckedAt.Equal(checkedAt) {
				t.Fatalf("recheck lost the original confirmation: %+v", req)
			}
		})
	}
}

func TestConfirmationExpiresWhileLoadingTeamsOrClaimingSend(t *testing.T) {
	for _, step := range []string{"teams", "claim"} {
		t.Run(step, func(t *testing.T) {
			now := confirmedNow
			expire := func() { now = now.Add(5 * time.Minute) }
			db := &publicationStub{teams: testConfirmedTeams()}
			if step == "teams" {
				db.onLoadTeams = expire
			} else {
				db.onClaim = expire
			}
			var rechecks int
			p := newPublisherTest(db, func(context.Context, ...kafka.Message) error {
				rechecks++
				return nil
			}, func(context.Context, string) (int64, error) {
				t.Fatal("sent confirmation that expired before the Telegram call")
				return 0, nil
			})
			p.now = func() time.Time { return now }
			if err := p.processPublication(t.Context(), store.Publication{Confirmed: checkedWeek(confirmedNow)}); err != nil {
				t.Fatal(err)
			}
			if rechecks != 1 {
				t.Fatalf("rechecks = %d, want 1", rechecks)
			}
			if step == "claim" && db.retryFrom != store.PublicationSending {
				t.Fatal("send claim remained reserved during the recheck")
			}
		})
	}
}

func TestFreshConfirmationRendersCorrectedPairsForEachStage(t *testing.T) {
	for _, stage := range []string{"preseason", "regular", "postseason"} {
		t.Run(stage, func(t *testing.T) {
			event := checkedWeek(confirmedNow)
			event.Target.Stage = stage
			if stage == "postseason" {
				event.Target.WeekIndex = 19
			}
			db := &publicationStub{teams: testConfirmedTeams()}
			p := newPublisherTest(db, nil, func(_ context.Context, text string) (int64, error) {
				for _, want := range []string{`*MEGA moved to \[Round 2\]*`, `T\-B\(CPU\) @ [A\_TL](t.me/some_user)`, "08 Dec 2026 10:30"} {
					if !strings.Contains(text, want) {
						t.Errorf("missing %q in %s", want, text)
					}
				}
				return 943, nil
			})
			if err := p.processPublication(t.Context(), store.Publication{Confirmed: event}); err != nil {
				t.Fatal(err)
			}
			if db.telegramID != 943 {
				t.Fatalf("Telegram ID = %d, want 943", db.telegramID)
			}
		})
	}
}

func TestEmptyFourthPreseasonWeekRendersTitleAndDeadline(t *testing.T) {
	event := checkedWeek(confirmedNow)
	event.Target.Stage, event.Target.WeekIndex = "preseason", 3
	event.Games = []schedule.Game{}
	db := &publicationStub{}
	p := newPublisherTest(db, nil, func(_ context.Context, text string) (int64, error) {
		if !strings.Contains(text, `*MEGA moved to \[Round 2\]*`) || !strings.Contains(text, "08 Dec 2026 10:30") {
			t.Errorf("missing title or deadline in %s", text)
		}
		if strings.Contains(text, " @ ") {
			t.Errorf("empty fixture rendered a pair: %s", text)
		}
		return 944, nil
	})
	if err := p.processPublication(t.Context(), store.Publication{Confirmed: event}); err != nil {
		t.Fatal(err)
	}
	if db.telegramID != 944 {
		t.Fatalf("Telegram ID = %d, want 944", db.telegramID)
	}
}

func TestNoSendWithUnknownTeams(t *testing.T) {
	db := &publicationStub{}
	p := newPublisherTest(db, nil, func(context.Context, string) (int64, error) {
		t.Fatal("sent a post with an unknown team")
		return 0, nil
	})
	if err := p.processPublication(t.Context(), store.Publication{Confirmed: checkedWeek(confirmedNow)}); err == nil {
		t.Fatal("no error for unknown teams")
	}
	if db.retryFrom != store.PublicationPending {
		t.Fatalf("retry expected for the pending publication, got %q", db.retryFrom)
	}
}

func TestOnlyKnownTelegramRefusalReturnsPublicationToPending(t *testing.T) {
	for _, tc := range []struct {
		name      string
		sendErr   error
		saveErr   error
		wantRetry bool
	}{
		{name: "lost response", sendErr: errors.New("connection reset")},
		{name: "failed result write", saveErr: errors.New("postgres unavailable")},
		{name: "explicit rejection", sendErr: telegram.ErrRejected, wantRetry: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &publicationStub{teams: testConfirmedTeams(), saveErr: tc.saveErr}
			p := newPublisherTest(db, nil, func(context.Context, string) (int64, error) {
				return 943, tc.sendErr
			})
			if err := p.processPublication(t.Context(), store.Publication{Confirmed: checkedWeek(confirmedNow)}); err == nil {
				t.Fatal("failure lost")
			}
			if retry := db.retryFrom == store.PublicationSending; retry != tc.wantRetry {
				t.Fatalf("retry = %v, want %v", retry, tc.wantRetry)
			}
		})
	}
}

func TestConfirmationConsumerRetriesSaveAndCommitBeforeNextFetch(t *testing.T) {
	failure := errors.New("postgres unavailable")
	var operations []string
	var saves int
	db := &publicationStub{onSave: func() error {
		saves++
		operations = append(operations, "save 0")
		if saves == 1 {
			return failure
		}
		return nil
	}}
	p := newPublisherTest(db, nil, nil)
	p.cfg.ProcessRetryInterval = time.Millisecond
	reader := &readerStub{
		event:   confirmationMessage(t, checkedWeek(confirmedNow)),
		onFetch: func(fetches int) { operations = append(operations, fmt.Sprintf("fetch %d", fetches-1)) },
		onCommit: func(commits int, message kafka.Message) error {
			operations = append(operations, fmt.Sprintf("commit %d", message.Offset))
			if commits == 1 {
				return errors.New("broker unavailable")
			}
			return nil
		},
	}
	p.reader = reader
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := p.consume(ctx, -100, make(chan struct{}, 1)); err != nil {
		t.Fatal(err)
	}
	const want = "[fetch 0 save 0 save 0 commit 0 commit 0 fetch 1]"
	if got := fmt.Sprint(operations); got != want {
		t.Fatalf("operations = %s, want %s", got, want)
	}
}

type publicationStub struct {
	publicationStore
	saved       store.Publication
	teams       map[string]weekmessage.Team
	teamLookups int
	onLoadTeams func()
	onClaim     func()
	onSave      func() error
	retryFrom   string
	telegramID  int64
	saveErr     error
}

func (s *publicationStub) SaveConfirmation(_ context.Context, pub store.Publication, _ time.Time) error {
	s.saved = pub
	if s.onSave != nil {
		return s.onSave()
	}
	return s.saveErr
}

func (s *publicationStub) PublicationTeams(context.Context, []string) (map[string]weekmessage.Team, error) {
	s.teamLookups++
	if s.onLoadTeams != nil {
		s.onLoadTeams()
	}
	return s.teams, nil
}

func (s *publicationStub) ClaimPublication(context.Context, store.Publication) (bool, error) {
	if s.onClaim != nil {
		s.onClaim()
	}
	return true, nil
}

func (s *publicationStub) SavePublished(_ context.Context, _ store.Publication, messageID int64) error {
	s.telegramID = messageID
	return s.saveErr
}

func (s *publicationStub) RetryPublication(_ context.Context, pub store.Publication, _ time.Time, _ string) error {
	s.retryFrom = pub.Status
	return nil
}

func (s *publicationStub) NoteUncertainPublication(context.Context, store.Publication, string) error {
	return nil
}

func (s *publicationStub) PublishRecheck(ctx context.Context, _ store.Publication, send func(context.Context) error) error {
	return send(ctx)
}

type recheckWriterFunc func(context.Context, ...kafka.Message) error

func (f recheckWriterFunc) WriteMessages(ctx context.Context, messages ...kafka.Message) error {
	return f(ctx, messages...)
}

type confirmedSenderFunc func(context.Context, string) (int64, error)

func (f confirmedSenderFunc) SendConfirmedWeekMessage(ctx context.Context, text string) (int64, error) {
	return f(ctx, text)
}

func newPublisherTest(db *publicationStub, write recheckWriterFunc, send confirmedSenderFunc) *ConfirmedProcessor {
	p := NewConfirmed(config.Config{
		TelegramChatID: "-100", ConfirmationMaxAge: 5 * time.Minute,
		ProcessRetryInterval: time.Minute, AnnounceDeadline: 16 * time.Hour,
	}, db, nil, write, send, zerolog.Nop())
	p.now = func() time.Time { return confirmedNow }
	return p
}

func testConfirmedTeams() map[string]weekmessage.Team {
	return map[string]weekmessage.Team{
		"Bucs":    {ShortName: "T-B", Player: "CPU"},
		"Falcons": {ShortName: "A_TL", Player: " @some_user "},
	}
}

type readerStub struct {
	event    kafka.Message
	fetches  int
	commits  int
	onFetch  func(int)
	onCommit func(int, kafka.Message) error
}

func (r *readerStub) FetchMessage(context.Context) (kafka.Message, error) {
	r.fetches++
	if r.onFetch != nil {
		r.onFetch(r.fetches)
	}
	if r.fetches > 1 {
		return kafka.Message{}, context.Canceled
	}
	return r.event, nil
}

func (r *readerStub) CommitMessages(_ context.Context, messages ...kafka.Message) error {
	r.commits++
	if r.onCommit != nil {
		return r.onCommit(r.commits, messages[0])
	}
	return nil
}

func confirmationMessage(t *testing.T, event schedule.Confirmed) kafka.Message {
	t.Helper()
	data, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	return kafka.Message{Key: []byte(event.SourceID), Value: data}
}
