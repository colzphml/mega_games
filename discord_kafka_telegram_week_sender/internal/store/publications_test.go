package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/colzphml/mega_games/internal/common/schedule"
)

func TestPublicationKeySeparatesChatsAndSeasons(t *testing.T) {
	s := newTestStore(t)
	ctx := t.Context()
	if err := s.EnsurePublicationSchema(ctx); err != nil {
		t.Fatal(err)
	}
	withRelease := time.Now().UTC()
	input := testPublication(withRelease.Add(-time.Minute))

	// Two Discord announcements for one week compete for one durable row.
	var group sync.WaitGroup
	for i := range 12 {
		group.Go(func() {
			pub := input
			pub.Confirmed.SourceID = fmt.Sprintf("discord-%d", i)
			if err := s.SaveConfirmation(ctx, pub, withRelease); err != nil {
				t.Errorf("save confirmation: %v", err)
			}
		})
	}
	group.Wait()

	toClaim, err := s.ListDuePublications(ctx, input.ChatID, withRelease)
	if err != nil || len(toClaim) != 1 {
		t.Fatalf("pending after concurrent saves = %v, %v, want one", toClaim, err)
	}

	var sends atomic.Int32
	for range 12 {
		group.Go(func() {
			claimed, err := s.ClaimPublication(ctx, toClaim[0])
			if err != nil {
				t.Errorf("claim publication: %v", err)
			}
			if claimed {
				sends.Add(1)
			}
		})
	}
	group.Wait()
	if sends.Load() != 1 {
		t.Fatalf("claims = %d, want one", sends.Load())
	}

	// A new process cannot reclaim a send with an unknown result.
	restarted := &Store{pool: s.pool, log: s.log}
	newer := input
	newer.Confirmed.CheckedAt = withRelease
	if err := restarted.SaveConfirmation(ctx, newer, withRelease); err != nil {
		t.Fatal(err)
	}
	pending, err := restarted.ListDuePublications(ctx, input.ChatID, withRelease.Add(time.Hour))
	if err != nil || len(pending) != 0 {
		t.Fatalf("restart picked an uncertain send: %v %v", pending, err)
	}
	if err := s.SavePublished(ctx, toClaim[0], 91); err != nil {
		t.Fatal(err)
	}
	if err := restarted.SaveConfirmation(ctx, newer, withRelease.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	var id int64
	if err := s.pool.QueryRow(ctx, "SELECT telegram_message_id FROM telegram_week_publications WHERE id=$1", toClaim[0].ID).Scan(&id); err != nil || id != 91 {
		t.Fatalf("stored Telegram message ID = %d, %v", id, err)
	}

	newer.ChatID++
	if err := s.SaveConfirmation(ctx, newer, withRelease); err != nil {
		t.Fatal(err)
	}
	newer.ChatID = input.ChatID
	newer.Confirmed.Target.SeasonIndex++
	if err := s.SaveConfirmation(ctx, newer, withRelease); err != nil {
		t.Fatal(err)
	}
	for _, chat := range []int64{input.ChatID, input.ChatID + 1} {
		pending, err := restarted.ListDuePublications(ctx, chat, withRelease)
		if err != nil || len(pending) != 1 {
			t.Fatalf("chat %d has pending %v, %v, want one", chat, pending, err)
		}
	}
}

func TestRecheckRetriesKafkaErrorAndSuppressesDuplicateAfterRestart(t *testing.T) {
	s := newTestStore(t)
	ctx := t.Context()
	if err := s.EnsurePublicationSchema(ctx); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	old := testPublication(now.Add(-time.Hour))
	old.NeedsRecheck = true
	if err := s.SaveConfirmation(ctx, old, now); err != nil {
		t.Fatal(err)
	}
	pending, err := s.ListDuePublications(ctx, old.ChatID, now)
	if err != nil || len(pending) != 1 {
		t.Fatalf("pending = %v, %v, want one", pending, err)
	}
	failure := errors.New("broker unavailable")
	if err := s.PublishRecheck(ctx, pending[0], func(context.Context) error { return failure }); !errors.Is(err, failure) {
		t.Fatalf("recheck error = %v, want %v", err, failure)
	}
	var requests atomic.Int32
	var workers sync.WaitGroup
	for range 4 {
		workers.Go(func() {
			if err := s.PublishRecheck(ctx, pending[0], func(context.Context) error {
				requests.Add(1)
				return nil
			}); err != nil {
				t.Errorf("publish recheck: %v", err)
			}
		})
	}
	workers.Wait()
	if requests.Load() != 1 {
		t.Fatalf("outgoing rechecks = %d, want 1", requests.Load())
	}

	restarted := &Store{pool: s.pool, log: s.log}
	duplicate := old
	duplicate.Confirmed.SourceID = "another-discord-message"
	if err := restarted.SaveConfirmation(ctx, duplicate, now); err != nil {
		t.Fatal(err)
	}
	pending, err = restarted.ListDuePublications(ctx, old.ChatID, now)
	if err != nil || len(pending) != 0 {
		t.Fatalf("restarted with already requested confirmation: %v, %v", pending, err)
	}

	// An update smaller than the DB timestamp precision still changes the revision.
	fresh := old
	fresh.Confirmed.CheckedAt = old.Confirmed.CheckedAt.Add(time.Nanosecond)
	fresh.Confirmed.Games = []schedule.Game{{GameID: 2, Away: "Giants", Home: "Rams"}}
	if err := restarted.SaveConfirmation(ctx, fresh, now); err != nil {
		t.Fatal(err)
	}
	pending, err = restarted.ListDuePublications(ctx, old.ChatID, now)
	if err != nil || len(pending) != 1 {
		t.Fatalf("new confirmation did not replace stale pairs: %v, %v", pending, err)
	}
	if pending[0].Confirmed.Games[0].Home != "Rams" || pending[0].Revision != 2 {
		t.Fatalf("new confirmation lost: %+v", pending[0])
	}
}

func testPublication(checkedAt time.Time) Publication {
	return Publication{
		ChatID: -100,
		Confirmed: schedule.Confirmed{
			Version: 1, Type: "schedule.confirmed", SourceID: "discord-message", Title: "Week 1",
			Target:    schedule.Target{League: "MEGA", SeasonIndex: 0, Stage: "regular", WeekIndex: 0},
			CheckedAt: checkedAt,
			Games:     []schedule.Game{{GameID: 1, Away: "Bucs", Home: "Falcons"}},
		},
	}
}
