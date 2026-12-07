package schedule

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

const confirmedJSON = `{"version":1,"type":"schedule.confirmed","source_id":"123","title":"Week 1","target":{"league":"MEGA","season_index":0,"stage":"regular","week_index":0},"checked_at":"2026-12-07T14:00:00.123456789Z","games":[{"game_id":10,"away":"Chiefs","home":"Bills"}]}`
const emptyPreseasonWeekJSON = `{"version":1,"type":"schedule.confirmed","source_id":"123","title":"Pre Season Week 4","target":{"league":"MEGA","season_index":0,"stage":"preseason","week_index":3},"checked_at":"2026-12-07T16:00:00+02:00","games":[]}`

func TestDecodeRequest(t *testing.T) {
	tests := []struct {
		name string
		data string
		want Request
	}{
		{"legacy", `{"season":"regular","week":1,"title":"Week 1"}`, Request{SourceID: "123", Title: "Week 1", Stage: "regular", Week: 1}},
		{"untitled legacy", `{"season":"regular","week":1}`, Request{SourceID: "123", Title: "MEGA has advanced to Regular Season Week 1", Stage: "regular", Week: 1}},
		{"named postseason round", `{"season":"postseason","week":0,"title":"MEGA has advanced to Post Season Wild Card"}`, Request{SourceID: "123", Title: "MEGA has advanced to Post Season Wild Card", Stage: "postseason"}},
		{"recheck", `{"version":1,"type":"schedule.recheck","source_id":"123","title":"Week 1","target":{"league":"MEGA","season_index":0,"stage":"regular","week_index":0},"checked_at":"2026-12-07T14:00:00.123456789Z"}`, Request{SourceID: "123", Title: "Week 1", Recheck: &Recheck{
			Version: 1, Type: "schedule.recheck", SourceID: "123", Title: "Week 1", Target: Target{League: "MEGA", Stage: "regular"}, CheckedAt: time.Date(2026, 12, 7, 14, 0, 0, 123456789, time.UTC),
		}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := DecodeRequest([]byte("123"), []byte(tc.data))
			if err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("DecodeRequest = %#v, %v, want %#v", got, err, tc.want)
			}
		})
	}
}

func TestDecodeConfirmedAndBuildRecheck(t *testing.T) {
	event, err := DecodeConfirmed([]byte("123"), []byte(confirmedJSON))
	if err != nil {
		t.Fatal(err)
	}
	want := Confirmed{Version: 1, Type: "schedule.confirmed", SourceID: "123", Title: "Week 1", Target: Target{League: "MEGA", Stage: "regular"}, CheckedAt: time.Date(2026, 12, 7, 14, 0, 0, 123456789, time.UTC), Games: []Game{{GameID: 10, Away: "Chiefs", Home: "Bills"}}}
	if !reflect.DeepEqual(event, want) {
		t.Fatalf("DecodeConfirmed = %#v, want %#v", event, want)
	}
	encoded, err := json.Marshal(event.Recheck())
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"version":1,"type":"schedule.recheck","source_id":"123","title":"Week 1","target":{"league":"MEGA","season_index":0,"stage":"regular","week_index":0},"checked_at":"2026-12-07T14:00:00.123456789Z"}`; string(encoded) != want {
		t.Fatalf("recheck = %s, want %s", encoded, want)
	}
}

func TestDecodeConfirmedRejectsInvalidEvents(t *testing.T) {
	tests := []struct{ name, old, replacement string }{
		{"version", `"version":1`, `"version":2`},
		{"type", `"schedule.confirmed"`, `"schedule.recheck"`},
		{"key mismatch", `"123"`, `"456"`},
		{"blank title", `"Week 1"`, `" "`},
		{"whitespace league", `"MEGA"`, `" MEGA"`},
		{"missing numeric season", `"season_index":0,`, ``},
		{"missing numeric week", `,"week_index":0`, ``},
		{"missing checked time", `"checked_at":"2026-12-07T14:00:00.123456789Z",`, ``},
		{"missing games", `,"games":[{"game_id":10,"away":"Chiefs","home":"Bills"}]`, ``},
		{"null games", `[{"game_id":10,"away":"Chiefs","home":"Bills"}]`, `null`},
		{"empty regular", `[{"game_id":10,"away":"Chiefs","home":"Bills"}]`, `[]`},
		{"zero game id", `"game_id":10`, `"game_id":0`},
		{"duplicates game id", `"home":"Bills"}`, `"home":"Bills"},{"game_id":10,"away":"Jaguars","home":"Raiders"}`},
		{"duplicates team", `"home":"Bills"}`, `"home":"Bills"},{"game_id":11,"away":"Bills","home":"Raiders"}`},
		{"same team", `"Bills"`, `"Chiefs"`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := DecodeConfirmed([]byte("123"), []byte(strings.Replace(confirmedJSON, tc.old, tc.replacement, 1))); err == nil {
				t.Fatal("accepted invalid confirmed event")
			}
		})
	}
}

func TestDecodeConfirmedAcceptsEmptyFourthPreseasonWeek(t *testing.T) {
	event, err := DecodeConfirmed([]byte("123"), []byte(emptyPreseasonWeekJSON))
	if err != nil || event.Games == nil || len(event.Games) != 0 || event.CheckedAt.Format(time.RFC3339Nano) != "2026-12-07T14:00:00Z" {
		t.Fatalf("DecodeConfirmed = %#v, %v, want empty confirmed week and UTC timestamp", event, err)
	}
}

func TestDecodeConfirmedRequiresGamesArrayForFourthPreseasonWeek(t *testing.T) {
	for _, field := range []string{`,"games":null`, ""} {
		data := strings.Replace(emptyPreseasonWeekJSON, `,"games":[]`, field, 1)
		if _, err := DecodeConfirmed([]byte("123"), []byte(data)); err == nil {
			t.Errorf("DecodeConfirmed accepted fourth preseason week without a games array: %s", data)
		}
	}
}

func TestDecodeConfirmedRequiresValidWeekGameCounts(t *testing.T) {
	tests := []struct {
		stage string
		week  int
		min   int
		max   int
	}{
		{StagePreseason, 0, 16, 16},
		{StagePreseason, 1, 16, 16},
		{StagePreseason, 2, 16, 16},
		{StagePreseason, 3, 0, 0},
		{StageRegular, 0, 1, 16},
		{StagePostseason, 18, 6, 6},
		{StagePostseason, 19, 4, 4},
		{StagePostseason, 20, 2, 2},
		{StagePostseason, 22, 1, 1},
	}
	var event Confirmed
	if err := json.Unmarshal([]byte(confirmedJSON), &event); err != nil {
		t.Fatal(err)
	}
	for _, tc := range tests {
		counts := []int{tc.min, tc.max + 1}
		if tc.min > 0 {
			counts = append(counts, tc.min-1)
		}
		if tc.max != tc.min {
			counts = append(counts, tc.max)
		}
		for _, count := range counts {
			t.Run(fmt.Sprintf("%s/%d/%d", tc.stage, tc.week, count), func(t *testing.T) {
				event.Target.Stage = tc.stage
				event.Target.WeekIndex = tc.week
				event.Games = make([]Game, count)
				for i := range event.Games {
					event.Games[i] = Game{GameID: int64(i + 1), Away: fmt.Sprintf("Away %d", i), Home: fmt.Sprintf("Home %d", i)}
				}
				data, err := json.Marshal(event)
				if err != nil {
					t.Fatal(err)
				}
				_, err = DecodeConfirmed([]byte(event.SourceID), data)
				wantValid := count >= tc.min && count <= tc.max
				if (err == nil) != wantValid {
					t.Fatalf("DecodeConfirmed with %d games returned %v, want valid=%t", count, err, wantValid)
				}
			})
		}
	}
}

func TestDecodeRequestRejectsInvalidEvents(t *testing.T) {
	for _, data := range []string{
		`{"season":"regular","title":"Week 1"}`,
		`{"season":"regular","week":0,"title":"Week 1"}`,
		`{"season":"offseason","week":1,"title":"Week 1"}`,
		`{"type":null,"season":"regular","week":1,"title":"Week 1"}`,
		`{"type":"schedule.confirmed","season":"regular","week":1,"title":"Week 1"}`,
		`{"version":2,"season":"regular","week":1,"title":"Week 1"}`,
		`{"version":2,"type":"schedule.recheck","source_id":"123","title":"Week 1","target":{"league":"MEGA","season_index":0,"stage":"regular","week_index":0},"checked_at":"2026-12-07T14:00:00Z"}`,
		`{"version":1,"type":"schedule.recheck","source_id":"123","title":"Week 1","target":{"league":"MEGA","season_index":0,"stage":"regular","week_index":0},"checked_at":"2026-12-07T14:00:00Z","games":[]}`,
	} {
		if _, err := DecodeRequest([]byte("123"), []byte(data)); err == nil {
			t.Errorf("accepted %s", data)
		}
	}
}
