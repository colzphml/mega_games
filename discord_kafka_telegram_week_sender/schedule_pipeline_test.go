package weeksender_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
	"github.com/segmentio/kafka-go"

	"github.com/colzphml/mega_games/discord_kafka_telegram_week_sender/internal/config"
	"github.com/colzphml/mega_games/discord_kafka_telegram_week_sender/internal/processor"
	"github.com/colzphml/mega_games/discord_kafka_telegram_week_sender/internal/store"
	"github.com/colzphml/mega_games/discord_kafka_telegram_week_sender/internal/telegram"
	"github.com/colzphml/mega_games/internal/common/brokertest"
	"github.com/colzphml/mega_games/internal/common/pgtest"
)

const (
	neonLagging int32 = iota
	neonWeek2
	neonCorrected
)

func TestSchedulePipelineWaitsForCorrectedWeekAndPostsOnce(t *testing.T) {
	pool := pgtest.NewPostgres(t)
	brokers := brokertest.NewKafka(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	prefix := fmt.Sprintf("schedule-e2e-%d", time.Now().UnixNano())
	inputTopic, confirmedTopic := prefix+"-input", prefix+"-confirmed"
	senderGroup := prefix + "-sender"
	addr := kafka.TCP(brokers...)
	broker := &kafka.Client{Addr: addr, Timeout: 3 * time.Second}
	created, err := broker.CreateTopics(ctx, &kafka.CreateTopicsRequest{Topics: []kafka.TopicConfig{
		{Topic: inputTopic, NumPartitions: 1, ReplicationFactor: 1},
		{Topic: confirmedTopic, NumPartitions: 1, ReplicationFactor: 1},
	}})
	if err != nil {
		t.Fatal(err)
	}
	for _, topic := range []string{inputTopic, confirmedTopic} {
		if err := created.Errors[topic]; err != nil {
			t.Fatalf("create topic %s: %v", topic, err)
		}
	}

	log := zerolog.Nop()
	db, err := store.New(ctx, pool.Config().ConnString(), log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := db.EnsurePublicationSchema(ctx); err != nil {
		t.Fatal(err)
	}
	var neonPhase atomic.Int32
	neon := startNeonFixture(t, pool, &neonPhase)
	startScheduleSync(t, ctx, pool, brokers, inputTopic, confirmedTopic, prefix+"-sync", neon.URL)

	const chatID = "-638"
	const telegramMessageID = 814
	var posts atomic.Int32
	postText := make(chan string, 1)
	telegramAPI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/botlocal/getMe":
			_, _ = io.WriteString(w, `{"ok":true,"result":{"id":1}}`)
		case "/botlocal/sendMessage":
			if neonPhase.Load() != neonCorrected {
				t.Error("Telegram received sendMessage before the corrected week was ready")
			}
			if err := r.ParseForm(); err != nil || r.Method != http.MethodPost ||
				r.PostForm.Get("chat_id") != chatID || r.PostForm.Get("parse_mode") != "MarkdownV2" {
				t.Errorf("unexpected Telegram request: %s %v (%v)", r.Method, r.PostForm, err)
			}
			if posts.Add(1) == 1 {
				postText <- r.PostForm.Get("text")
			}
			_, _ = fmt.Fprintf(w, `{"ok":true,"result":{"message_id":%d}}`, telegramMessageID)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(telegramAPI.Close)
	bot, err := telegram.NewWithEndpoint("local", chatID, telegramAPI.URL+"/bot%s/%s", log)
	if err != nil {
		t.Fatal(err)
	}
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers, Topic: confirmedTopic, GroupID: senderGroup,
		MinBytes: 1, MaxBytes: 10e6, MaxWait: 200 * time.Millisecond, StartOffset: kafka.FirstOffset,
	})
	t.Cleanup(func() { _ = reader.Close() })
	input := &kafka.Writer{Addr: addr, Topic: inputTopic, BatchTimeout: 10 * time.Millisecond, RequiredAcks: kafka.RequireAll}
	t.Cleanup(func() { _ = input.Close() })

	const title = "MEGA has advanced to Pre Season Week 2"
	const rawWeek = `{"season":"preseason","week":2,"title":"` + title + `"}`
	now := time.Now()
	// Discord snowflakes encode time as milliseconds since 2015-01-01.
	firstSource := (now.Add(-time.Minute).UnixMilli() - 1420070400000) << 22
	firstID, secondID := strconv.FormatInt(firstSource, 10), strconv.FormatInt(firstSource+1, 10)
	publishWeek := func(sourceID string) {
		t.Helper()
		if err := input.WriteMessages(ctx, kafka.Message{Key: []byte(sourceID), Value: []byte(rawWeek)}); err != nil {
			t.Fatal(err)
		}
	}
	publishWeek(firstID)
	waitForPipeline(t, ctx, "the first request retried while the API reports Week 1", func() (bool, error) {
		var pending int
		err := pool.QueryRow(ctx, `SELECT count(*) FROM neon_schedule_requests
			WHERE status = 'pending' AND attempt >= 2 AND last_error = 'Discord target differs from active NeonSportz week'`).Scan(&pending)
		return pending == 1, err
	})
	var earlyConfirmations int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM neon_schedule_outbox`).Scan(&earlyConfirmations); err != nil || earlyConfirmations != 0 {
		t.Fatalf("confirmations before Week 2 = %d, err = %v", earlyConfirmations, err)
	}

	// Hold the sender until the first genuine Kafka confirmation has expired.
	const maxAge = 5 * time.Second
	neonPhase.Store(neonWeek2)
	waitForPipeline(t, ctx, "the original Week 2 confirmation to expire", func() (bool, error) {
		var checkedAt time.Time
		err := pool.QueryRow(ctx, `SELECT checked_at::timestamptz FROM neon_schedule_outbox WHERE source_id = $1 AND sent_at IS NOT NULL`,
			firstID).Scan(&checkedAt)
		return time.Since(checkedAt) >= maxAge, err
	})
	// Keep the recheck waiting until the API exposes the corrected pairs.
	neonPhase.Store(neonLagging)

	publisher := processor.NewConfirmed(config.Config{
		TelegramChatID: chatID, ConfirmationMaxAge: maxAge,
		ProcessRetryInterval: 100 * time.Millisecond, AnnounceDeadline: time.Hour,
	}, db, reader, input, bot, log)
	publisherCtx, stopPublisher := context.WithCancel(ctx)
	publisherDone := make(chan struct{})
	var publisherErr error
	go func() {
		defer close(publisherDone)
		publisherErr = publisher.Run(publisherCtx)
	}()
	t.Cleanup(func() {
		stopPublisher()
		<-publisherDone
		if publisherErr != nil {
			t.Errorf("run Telegram publisher: %v", publisherErr)
		}
	})

	publishWeek(secondID)
	waitForPipeline(t, ctx, "the recheck and second announcement are waiting for Week 2", func() (bool, error) {
		var pending int
		err := pool.QueryRow(ctx, `SELECT count(*) FROM neon_schedule_requests
			WHERE status = 'pending' AND last_error = 'Discord target differs from active NeonSportz week'
			AND ((source_id = $1 AND recheck_of <> '') OR (source_id = $2 AND recheck_of = ''))`,
			firstID, secondID).Scan(&pending)
		return pending == 2, err
	})
	if got := posts.Load(); got != 0 {
		t.Fatalf("sendMessage calls before corrected confirmation = %d, want 0", got)
	}

	neonPhase.Store(neonCorrected)
	waitForPipeline(t, ctx, "the second announcement and the recheck delivered fresh Kafka confirmations", func() (bool, error) {
		var count int
		err := pool.QueryRow(ctx, `SELECT count(*) FROM neon_schedule_outbox WHERE sent_at IS NOT NULL`).Scan(&count)
		return count == 3, err
	})
	waitForPipeline(t, ctx, "Telegram publisher committed all three confirmations", func() (bool, error) {
		offsets, err := broker.OffsetFetch(ctx, &kafka.OffsetFetchRequest{
			GroupID: senderGroup, Topics: map[string][]int{confirmedTopic: {0}},
		})
		if err != nil {
			return false, err
		}
		if offsets.Error != nil {
			return false, offsets.Error
		}
		partitions := offsets.Topics[confirmedTopic]
		return len(partitions) == 1 && partitions[0].Error == nil && partitions[0].CommittedOffset >= 3, nil
	})
	waitForPipeline(t, ctx, "Telegram message ID was saved", func() (bool, error) {
		var count int
		err := pool.QueryRow(ctx, `SELECT count(*) FROM telegram_week_publications
			WHERE chat_id = $1 AND league = 'MEGA' AND season_index = 1 AND stage = 'preseason'
			AND week_index = 1 AND status = 'sent' AND telegram_message_id = $2`,
			int64(-638), int64(telegramMessageID)).Scan(&count)
		return count == 1, err
	})
	var publicationRows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM telegram_week_publications`).Scan(&publicationRows); err != nil || publicationRows != 1 {
		t.Fatalf("publication rows after consuming all confirmations = %d, want 1 (err = %v)", publicationRows, err)
	}
	stopPublisher()
	<-publisherDone
	if got := posts.Load(); got != 1 {
		t.Fatalf("sendMessage calls = %d, want 1", got)
	}
	text := <-postText
	if !strings.Contains(text, "*"+title+"*") || !strings.Contains(text, "[NYG](t.me/nygcoach) @ [CLE](t.me/clecoach)") ||
		!strings.Contains(text, `Saints\(CPU\) @ Ravens\(CPU\)`) || strings.Contains(text, "[NYG](t.me/nygcoach) @ Ravens") {
		t.Fatalf("Telegram text did not use both corrected pairs and the team directory:\n%s", text)
	}
}

func startScheduleSync(t *testing.T, ctx context.Context, pool *pgxpool.Pool, brokers []string, inputTopic, confirmedTopic, group, neonURL string) {
	t.Helper()
	binary := filepath.Join(t.TempDir(), "schedule-sync")
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, "../schedule_sync/cmd/schedule-sync")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build schedule-sync: %v\n%s", err, output)
	}
	processCtx, stop := context.WithCancel(ctx)
	cmd := exec.CommandContext(processCtx, binary)
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	cmd.WaitDelay = 5 * time.Second
	pg := pool.Config().ConnConfig
	cmd.Env = append(os.Environ(),
		"KAFKA_BROKERS="+strings.Join(brokers, ","),
		"KAFKA_WEEK_TOPIC="+inputTopic,
		"KAFKA_SCHEDULE_CONFIRMED_TOPIC="+confirmedTopic,
		"KAFKA_WEEK_CONSUMER_GROUP="+group,
		"KAFKA_READ_TIMEOUT=1s",
		"POSTGRES_HOST="+pg.Host,
		"POSTGRES_PORT="+strconv.Itoa(int(pg.Port)),
		"POSTGRES_USER="+pg.User,
		"POSTGRES_PASSWORD="+pg.Password,
		"POSTGRES_DB="+pg.Database,
		"POSTGRES_SSLMODE=disable",
		"NEON_BASE_URL="+neonURL,
		"NEON_LEAGUE=MEGA",
		"SCHEDULE_SYNC_INTERVAL=24h",
		"SCHEDULE_RETRY_INTERVAL=200ms",
		"HEALTH_ADDR=127.0.0.1:0",
	)
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	if err := cmd.Start(); err != nil {
		stop()
		t.Fatalf("start schedule-sync: %v", err)
	}
	t.Cleanup(func() {
		stop()
		if err := cmd.Wait(); t.Failed() {
			t.Logf("schedule-sync exit = %v\n%s", err, output.String())
		}
	})
}

func startNeonFixture(t *testing.T, pool *pgxpool.Pool, phase *atomic.Int32) *httptest.Server {
	t.Helper()
	fixture := func(name string) string {
		t.Helper()
		body, err := os.ReadFile(filepath.Join("..", "schedule_sync", "internal", "neon", "testdata", name+".json"))
		if err != nil {
			t.Fatal(err)
		}
		return string(body)
	}
	const leaguePath = "/api/leagues/MEGA/"
	const gamesPath = leaguePath + "games/?"
	const seasonQuery = "seasonIndex=1&size=100"
	week := fixture("preseason-week2")
	league := fixture("league")
	laggingLeague := strings.Replace(league, `"week": 1`, `"week": 0`, 1)
	if league == laggingLeague {
		t.Fatal("league fixture must have active Week 2")
	}
	pages := map[string]string{
		gamesPath + seasonQuery:             fixture("season1-1"),
		gamesPath + "page=2&" + seasonQuery: fixture("season1-2"),
		gamesPath + "page=3&" + seasonQuery: fixture("season1-3"),
		gamesPath + "page=4&" + seasonQuery: fixture("season1-4"),
	}
	updatedFirstPage := swapFixtureHomeTeams(t, pages[gamesPath+seasonQuery])
	updatedWeek := swapFixtureHomeTeams(t, week)

	if _, err := pool.Exec(t.Context(), `INSERT INTO teams (name, short_name, player)
		SELECT DISTINCT name, name, 'CPU'
		FROM jsonb_array_elements($1::jsonb->'results') AS game
		CROSS JOIN LATERAL (VALUES (game->'homeTeam'->>'teamName'), (game->'awayTeam'->>'teamName')) AS team(name)
		ON CONFLICT DO NOTHING`, week); err != nil {
		t.Fatal(err)
	}
	pgtest.ApplySchema(t, pool,
		`UPDATE teams SET short_name = 'NYG', player = '@nygcoach' WHERE name = 'Giants'`,
		`UPDATE teams SET short_name = 'CLE', player = '@clecoach' WHERE name = 'Browns'`,
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body string
		switch request := r.URL.RequestURI(); request {
		case leaguePath:
			body = laggingLeague
			if phase.Load() != neonLagging {
				body = league
			}
		case gamesPath + seasonQuery:
			body = pages[request]
			if phase.Load() == neonCorrected {
				body = updatedFirstPage
			}
		case gamesPath + seasonQuery + "&stageIndex=0&weekIndex=1":
			body = week
			if phase.Load() == neonCorrected {
				body = updatedWeek
			}
		default:
			body = pages[request]
		}
		if body == "" {
			t.Errorf("unexpected NeonSportz request %s", r.URL.RequestURI())
			http.NotFound(w, r)
			return
		}
		_, _ = io.WriteString(w, strings.ReplaceAll(body, "https://neonsportz.com", "http://"+r.Host))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func swapFixtureHomeTeams(t *testing.T, body string) string {
	t.Helper()
	var page map[string]json.RawMessage
	if err := json.Unmarshal([]byte(body), &page); err != nil {
		t.Fatal(err)
	}
	var games []map[string]json.RawMessage
	if err := json.Unmarshal(page["results"], &games); err != nil {
		t.Fatal(err)
	}
	var giantsGame, saintsGame map[string]json.RawMessage
	for _, game := range games {
		switch string(game["pk"]) {
		case "45762901":
			giantsGame = game
		case "45762902":
			saintsGame = game
		}
	}
	if giantsGame == nil || saintsGame == nil {
		t.Fatal("missing games for the Week 2 correction")
	}
	giantsGame["homeTeam"], saintsGame["homeTeam"] = saintsGame["homeTeam"], giantsGame["homeTeam"]
	results, err := json.Marshal(games)
	if err != nil {
		t.Fatal(err)
	}
	page["results"] = results
	updated, err := json.Marshal(page)
	if err != nil {
		t.Fatal(err)
	}
	return string(updated)
}

func waitForPipeline(t *testing.T, ctx context.Context, description string, condition func() (bool, error)) {
	t.Helper()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		ok, err := condition()
		if ok && err == nil {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("wait for %s: %v (last error: %v)", description, ctx.Err(), err)
		case <-ticker.C:
		}
	}
}
