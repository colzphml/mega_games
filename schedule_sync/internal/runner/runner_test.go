package runner

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/colzphml/mega_games/internal/common/schedule"
	"github.com/colzphml/mega_games/schedule_sync/internal/neon"
	"github.com/rs/zerolog"
	"github.com/segmentio/kafka-go"
)

func TestUnseenRequestUsesDiscordTime(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name      string
		key       string
		kafkaTime time.Time
		want      bool
	}{
		{"current Discord message", testSnowflake(now.Add(-time.Hour)), time.Time{}, true},
		{"old Discord replay with a new Kafka timestamp", testSnowflake(now.Add(-48 * time.Hour)), now, false},
		{"future Discord message", testSnowflake(now.Add(time.Hour)), now, false},
		{"synthetic key with Kafka timestamp", "test-request", now.Add(-time.Hour), true},
		{"synthetic key without timestamp", "test-request", time.Time{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isCurrentSource(tc.key, tc.kafkaTime, now); got != tc.want {
				t.Fatalf("current = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestRequestCoordinates(t *testing.T) {
	preseason := schedule.Target{League: "MEGA", SeasonIndex: 1, Stage: "preseason", WeekIndex: 1}
	postseason := schedule.Target{League: "MEGA", SeasonIndex: 0, Stage: "postseason", WeekIndex: 22}
	for _, tc := range []struct {
		name     string
		metadata neon.Metadata
		pinned   *schedule.Target
		want     result
	}{
		{"initial exact match", neon.Metadata{League: "MEGA", SeasonIndex: 1, Stage: 0, Week: 1}, nil, ready},
		{"initial API behind", neon.Metadata{League: "MEGA", SeasonIndex: 1, Stage: 0, Week: 0}, nil, waitForWeek},
		{"initial API ahead in same stage", neon.Metadata{League: "MEGA", SeasonIndex: 1, Stage: 0, Week: 2}, nil, outdated},
		{"initial rollover ambiguous", neon.Metadata{League: "MEGA", SeasonIndex: 0, Stage: 2, Week: 5}, nil, wait},
		{"pinned exact match", neon.Metadata{League: "MEGA", SeasonIndex: 1, Stage: 0, Week: 1}, &preseason, ready},
		{"pinned previous season", neon.Metadata{League: "MEGA", SeasonIndex: 1, Stage: 0, Week: 1}, &postseason, outdated},
		{"pinned next season", neon.Metadata{League: "MEGA", SeasonIndex: 0, Stage: 2, Week: 5}, &preseason, wait},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := schedule.Request{SourceID: "test", Stage: "preseason", Week: 2, Title: "Preseason Week 2"}
			got, state, err := resolveTarget(request, tc.pinned, tc.metadata)
			if err != nil || state != tc.want || state == ready && got != preseason {
				t.Fatalf("target = %+v, state = %v, error = %v", got, state, err)
			}
		})
	}
}

func TestMissingWeekCannotConfirmAnEmptySchedule(t *testing.T) {
	target := schedule.Target{League: "MEGA", SeasonIndex: 1, Stage: "preseason", WeekIndex: 3}
	api := testAPI()
	api.week = []schedule.Game{}
	runner := &Runner{source: api}
	if _, _, err := runner.matchWeek(context.Background(), target); err == nil {
		t.Fatal("an absent fourth preseason week was confirmed as empty")
	}

	api.season.Weeks = append(api.season.Weeks, neon.Week{Stage: "preseason", WeekIndex: 3, Games: []schedule.Game{}})
	_, games, err := runner.matchWeek(context.Background(), target)
	if err != nil || games == nil || len(games) != 0 {
		t.Fatalf("verified empty week returned games = %v, error = %v", games, err)
	}
}

func TestConsumeRetriesOffsetUntilDurable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	reader := &testReader{ctx: ctx, stop: cancel}
	accept := func(_ context.Context, message kafka.Message) error {
		reader.operations = append(reader.operations, fmt.Sprintf("accept %d", message.Offset))
		if len(reader.operations) == 2 {
			return errors.New("postgres unavailable")
		}
		return nil
	}
	consume(ctx, reader, accept, time.Millisecond, zerolog.Nop())
	want := "[fetch 0 accept 0 accept 0 commit 0 fetch 1 accept 1 commit 1]"
	if got := fmt.Sprint(reader.operations); got != want {
		t.Fatalf("operations = %s, want %s", got, want)
	}
}

func testSnowflake(at time.Time) string {
	return fmt.Sprint((at.UnixMilli() - 1420070400000) << 22)
}

type testReader struct {
	ctx        context.Context
	stop       context.CancelFunc
	operations []string
	next       int64
}

func (r *testReader) FetchMessage(_ context.Context) (kafka.Message, error) {
	if err := r.ctx.Err(); err != nil {
		return kafka.Message{}, err
	}
	offset := r.next
	r.next++
	r.operations = append(r.operations, fmt.Sprintf("fetch %d", offset))
	return kafka.Message{Offset: offset}, nil
}

func (r *testReader) CommitMessages(_ context.Context, messages ...kafka.Message) error {
	offset := messages[0].Offset
	r.operations = append(r.operations, fmt.Sprintf("commit %d", offset))
	if offset == 1 {
		r.stop()
	}
	return nil
}
