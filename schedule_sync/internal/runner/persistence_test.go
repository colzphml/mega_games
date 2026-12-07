package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/colzphml/mega_games/internal/common/pgtest"
	"github.com/colzphml/mega_games/internal/common/schedule"
	"github.com/colzphml/mega_games/schedule_sync/internal/neon"
	"github.com/colzphml/mega_games/schedule_sync/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
	"github.com/segmentio/kafka-go"
)

func TestRefreshPreservesHistoryAndDoesNotConfirm(t *testing.T) {
	ctx := context.Background()
	pool, database := testStore(t)
	api := testAPI()
	writer := &testWriter{}
	runner := New(database, api, nil, writer, time.Hour, time.Millisecond, zerolog.Nop())

	if err := runner.refresh(ctx); err != nil {
		t.Fatal(err)
	}
	api.seasonError = errors.New("last page unavailable")
	if err := runner.refresh(ctx); err == nil {
		t.Fatal("partial season refresh succeeded")
	}
	checkCount(t, pool, "neon_schedule_snapshots", 1)

	api.seasonError = nil
	api.season = fixtureSeason("Bills", "Jets")
	api.meta.Stage, api.meta.Week = 1, 0
	if err := runner.refresh(ctx); err == nil {
		t.Fatal("snapshot without the active regular week succeeded")
	}
	checkCount(t, pool, "neon_schedule_snapshots", 1)

	api.meta.Stage = 3
	if err := runner.refresh(ctx); err != nil {
		t.Fatalf("offseason refresh failed: %v", err)
	}
	rows, err := pool.Query(ctx, `SELECT schedule #>> '{Weeks,0,Games,0,home}' FROM neon_schedule_snapshots ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for _, want := range []string{"Dolphins", "Jets"} {
		var got string
		if !rows.Next() || rows.Scan(&got) != nil || got != want {
			t.Fatalf("snapshot home = %q, want %q", got, want)
		}
	}
	if rows.Next() || rows.Err() != nil {
		t.Fatalf("expected two snapshots, rows error = %v", rows.Err())
	}
	checkCount(t, pool, "neon_schedule_outbox", 0)
	if len(writer.writes) != 0 {
		t.Fatalf("daily refresh sent %d confirmations", len(writer.writes))
	}
}

func TestSameStageRequestSurvivesLateWeekImport(t *testing.T) {
	ctx := t.Context()
	pool, database := testStore(t)
	api := testAPI()
	api.meta.Week = 0
	runner := New(database, api, nil, &testWriter{}, time.Hour, 0, zerolog.Nop())
	message := kafka.Message{Key: []byte("delayed-import"), Time: time.Now(),
		Value: []byte(`{"season":"preseason","week":2,"title":"Preseason Week 2"}`)}
	if err := runner.accept(ctx, message); err != nil {
		t.Fatal(err)
	}
	if err := runner.processRequest(ctx); err != nil {
		t.Fatal(err)
	}
	checkCount(t, pool, "neon_schedule_outbox", 0)
	var seasonIndex, weekIndex *int
	var status string
	if err := pool.QueryRow(ctx, `
		UPDATE neon_schedule_requests SET kafka_time = $1 WHERE source_id = $2
		RETURNING status, (target->>'season_index')::int, (target->>'week_index')::int`,
		time.Now().Add(-sourceMaxAge-time.Hour), string(message.Key),
	).Scan(&status, &seasonIndex, &weekIndex); err != nil {
		t.Fatal(err)
	}
	if status != "pending" || seasonIndex == nil || *seasonIndex != 1 || weekIndex == nil || *weekIndex != 1 {
		t.Fatalf("expected a pending request pinned to season 1 week 1, got status %q, season %v, week %v",
			status, seasonIndex, weekIndex)
	}

	api.meta.Week = 1
	if err := runner.processRequest(ctx); err != nil {
		t.Fatal(err)
	}
	checkCount(t, pool, "neon_schedule_outbox", 1)
}

func TestWildCardRequestWaitsForCompleteImport(t *testing.T) {
	ctx := t.Context()
	pool, database := testStore(t)
	api := testAPI()
	api.meta.Stage, api.meta.Week = 1, 17
	writer := &testWriter{}
	runner := New(database, api, nil, writer, time.Hour, 0, zerolog.Nop())
	now := time.Now()
	const title = "MEGA has advanced to Post Season Wild Card"
	message := kafka.Message{
		Key: []byte(testSnowflake(now)), Time: now,
		Value: []byte(`{"season":"postseason","week":0,"title":"` + title + `"}`),
	}
	if err := runner.accept(ctx, message); err != nil {
		t.Fatal(err)
	}

	checkStatus := func(want string) {
		t.Helper()
		var got string
		err := pool.QueryRow(ctx, `SELECT status FROM neon_schedule_requests WHERE source_id = $1`, string(message.Key)).Scan(&got)
		if err != nil || got != want {
			t.Fatalf("Wild Card request status = %q, want %q, error = %v", got, want, err)
		}
	}
	checkPending := func() {
		t.Helper()
		if err := runner.processRequest(ctx); err != nil {
			t.Fatal(err)
		}
		checkStatus("pending")
		checkCount(t, pool, "neon_schedule_outbox", 0)
		if err := runner.publish(ctx); !errors.Is(err, errNothingDue) {
			t.Fatalf("publish before the Wild Card import completed: %v", err)
		}
		if len(writer.writes) != 0 {
			t.Fatalf("published %d events before the Wild Card import completed", len(writer.writes))
		}
	}
	checkPending()

	api.meta.Stage, api.meta.Week = 2, 1
	// The normalized season omits the partial round, and the week endpoint reports it as incomplete.
	api.week, api.weekError = nil, neon.ErrIncomplete
	checkPending()

	target := schedule.Target{League: "MEGA", SeasonIndex: 1, Stage: "postseason", WeekIndex: 18}
	games := []schedule.Game{
		{GameID: 321, Away: "Chargers", Home: "Texans"},
		{GameID: 322, Away: "Steelers", Home: "Ravens"},
		{GameID: 323, Away: "Broncos", Home: "Bills"},
		{GameID: 324, Away: "Packers", Home: "Eagles"},
		{GameID: 325, Away: "Commanders", Home: "Buccaneers"},
		{GameID: 326, Away: "Vikings", Home: "Rams"},
	}
	api.season.Weeks = append(api.season.Weeks, neon.Week{Stage: "postseason", WeekIndex: 18, Games: games})
	api.week, api.weekError = games, nil
	if err := runner.processRequest(ctx); err != nil {
		t.Fatal(err)
	}
	checkStatus("confirmed")
	checkCount(t, pool, "neon_schedule_snapshots", 1)
	checkCount(t, pool, "neon_schedule_outbox", 1)
	var payload []byte
	if err := pool.QueryRow(ctx, `SELECT payload FROM neon_schedule_outbox WHERE source_id = $1`, string(message.Key)).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	if err := runner.publish(ctx); err != nil {
		t.Fatal(err)
	}
	if len(writer.writes) != 1 || !bytes.Equal(writer.writes[0].Key, message.Key) || !bytes.Equal(writer.writes[0].Value, payload) {
		t.Fatalf("published events differ from the stored Wild Card confirmation: %v", writer.writes)
	}
	confirmed, err := schedule.DecodeConfirmed(message.Key, payload)
	if err != nil || confirmed.Title != title || confirmed.Target != target || !slices.Equal(confirmed.Games, games) {
		t.Fatalf("confirmed schedule = %+v, error = %v", confirmed, err)
	}

	if err := runner.accept(ctx, message); err != nil {
		t.Fatal(err)
	}
	if err := runner.processRequest(ctx); !errors.Is(err, errNothingDue) {
		t.Fatalf("process duplicate Wild Card request: %v", err)
	}
	if err := runner.publish(ctx); !errors.Is(err, errNothingDue) {
		t.Fatalf("publish duplicate Wild Card confirmation: %v", err)
	}
	checkCount(t, pool, "neon_schedule_requests", 1)
	checkCount(t, pool, "neon_schedule_outbox", 1)
	if len(writer.writes) != 1 {
		t.Fatalf("total published confirmations = %d, want 1", len(writer.writes))
	}
}

func TestStoredConfirmationResumesAfterRestart(t *testing.T) {
	ctx := context.Background()
	pool, database := testStore(t)
	api := testAPI()
	writer := &testWriter{err: errors.New("broker unavailable")}
	first := New(database, api, nil, writer, time.Hour, 0, zerolog.Nop())
	now := time.Now()
	message := kafka.Message{Key: []byte(testSnowflake(now)), Time: now, Value: []byte(`{"season":"preseason","week":2,"title":"Preseason Week 2"}`)}
	if err := first.accept(ctx, message); err != nil {
		t.Fatal(err)
	}
	if err := first.accept(ctx, message); err != nil {
		t.Fatal(err)
	}
	checkCount(t, pool, "neon_schedule_requests", 1)

	api.updatedSeason = fixtureSeason("Bills", "Jets")
	api.week = api.updatedSeason.Weeks[0].Games
	if err := first.processRequest(ctx); err != nil {
		t.Fatal(err)
	}
	checkCount(t, pool, "neon_schedule_snapshots", 1)
	checkCount(t, pool, "neon_schedule_outbox", 1)
	if api.seasonReads != 2 {
		t.Fatalf("full season reads = %d, want 2 after changed pairs", api.seasonReads)
	}

	if err := first.publish(ctx); err == nil || !errors.Is(err, writer.err) {
		t.Fatalf("first publish error = %v, want broker failure", err)
	}
	api.seasonError = errors.New("API unavailable after restart")
	secondWriter := &testWriter{}
	second := New(store.New(pool), api, nil, secondWriter, time.Hour, time.Millisecond, zerolog.Nop())
	if err := second.publish(ctx); err != nil {
		t.Fatal(err)
	}
	if err := second.publish(ctx); !errors.Is(err, errNothingDue) {
		t.Fatalf("publish already acknowledged confirmation: %v", err)
	}
	if len(secondWriter.writes) != 1 || !bytes.Equal(secondWriter.writes[0].Value, writer.writes[0].Value) {
		t.Fatal("restart did not publish the same stored confirmation")
	}
	confirmed, err := schedule.DecodeConfirmed(message.Key, secondWriter.writes[0].Value)
	if err != nil || len(confirmed.Games) != 16 || confirmed.Games[0].Home != "Jets" {
		t.Fatalf("confirmed schedule = %+v, error %v", confirmed, err)
	}

	recheck, err := json.Marshal(confirmed.Recheck())
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := second.accept(ctx, kafka.Message{Key: message.Key, Value: recheck}); err != nil {
			t.Fatal(err)
		}
	}
	checkCount(t, pool, "neon_schedule_requests", 2)
	delayed, err := schedule.DecodeRequest(message.Key, recheck)
	if err != nil {
		t.Fatal(err)
	}
	delayed.Recheck.Target.SeasonIndex++
	if err := database.Accept(ctx, delayed, time.Time{}, true); err != nil {
		t.Fatal(err)
	}
	checkCount(t, pool, "neon_schedule_requests", 2)
	api.meta.SeasonIndex++
	if err := second.processRequest(ctx); err != nil {
		t.Fatal(err)
	}
	var status string
	if err := pool.QueryRow(ctx, `SELECT status FROM neon_schedule_requests WHERE recheck_of <> ''`).Scan(&status); err != nil || status != "outdated" {
		t.Fatalf("superseded recheck status = %q, error = %v", status, err)
	}
	checkCount(t, pool, "neon_schedule_outbox", 1)
}

func TestChangedMetadataKeepsPinnedRequestWithoutConfirmation(t *testing.T) {
	ctx := context.Background()
	pool, database := testStore(t)
	api := testAPI()
	api.finalMeta = &neon.Metadata{League: "MEGA", SeasonIndex: 1, Stage: 0, Week: 2}
	runner := New(database, api, nil, &testWriter{}, time.Hour, time.Millisecond, zerolog.Nop())
	now := time.Now()
	if err := runner.accept(ctx, kafka.Message{Key: []byte(testSnowflake(now)), Time: now, Value: []byte(`{"season":"preseason","week":2,"title":"Preseason Week 2"}`)}); err != nil {
		t.Fatal(err)
	}
	if err := runner.processRequest(ctx); err != nil {
		t.Fatal(err)
	}
	checkCount(t, pool, "neon_schedule_outbox", 0)
	var week int
	if err := pool.QueryRow(ctx, `SELECT (target->>'week_index')::int FROM neon_schedule_requests`).Scan(&week); err != nil || week != 1 {
		t.Fatalf("pinned week index = %d, error = %v", week, err)
	}
}

func testStore(t *testing.T) (*pgxpool.Pool, *store.Store) {
	t.Helper()
	pool := pgtest.NewPostgres(t)
	database := store.New(pool)
	if err := database.EnsureSchema(context.Background()); err != nil {
		t.Fatal(err)
	}
	return pool, database
}

func checkCount(t *testing.T, pool *pgxpool.Pool, table string, want int) {
	t.Helper()
	var got int
	err := pool.QueryRow(context.Background(), `SELECT count(*) FROM `+table).Scan(&got)
	if err != nil || got != want {
		t.Fatalf("count in %s = %d, want %d, error = %v", table, got, want, err)
	}
}

func fixtureSeason(away, home string) neon.Season {
	games := []schedule.Game{{GameID: 8, Away: away, Home: home}}
	for i := 1; i < 16; i++ {
		games = append(games, schedule.Game{
			GameID: int64(8 + i),
			Away:   fmt.Sprintf("Away %d", i),
			Home:   fmt.Sprintf("Home %d", i),
		})
	}
	return neon.Season{
		League: "MEGA", SeasonIndex: 1,
		Weeks: []neon.Week{{Stage: "preseason", WeekIndex: 1, Games: games}},
	}
}

type fakeNeon struct {
	meta          neon.Metadata
	finalMeta     *neon.Metadata
	metaReads     int
	season        neon.Season
	updatedSeason neon.Season
	week          []schedule.Game
	weekError     error
	seasonError   error
	seasonReads   int
}

func testAPI() *fakeNeon {
	season := fixtureSeason("Bills", "Dolphins")
	return &fakeNeon{
		meta:   neon.Metadata{League: "MEGA", SeasonIndex: 1, Stage: 0, Week: 1},
		season: season,
		week:   season.Weeks[0].Games,
	}
}

func (f *fakeNeon) Metadata(context.Context) (neon.Metadata, error) {
	f.metaReads++
	if f.metaReads > 1 && f.finalMeta != nil {
		return *f.finalMeta, nil
	}
	return f.meta, nil
}

func (f *fakeNeon) Season(context.Context, int) (neon.Season, error) {
	f.seasonReads++
	if f.seasonReads > 1 && f.updatedSeason.League != "" {
		return f.updatedSeason, f.seasonError
	}
	return f.season, f.seasonError
}

func (f *fakeNeon) Week(context.Context, schedule.Target) ([]schedule.Game, error) {
	return f.week, f.weekError
}

type testWriter struct {
	err    error
	writes []kafka.Message
}

func (w *testWriter) WriteMessages(_ context.Context, messages ...kafka.Message) error {
	w.writes = append(w.writes, messages...)
	return w.err
}
