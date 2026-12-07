package neon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/colzphml/mega_games/internal/common/schedule"
)

const leaguePath = "/api/leagues/MEGA/"
const gamesPath = leaguePath + "games/?"

func TestMetadataAndDiscordTargetMapping(t *testing.T) {
	client, _ := fixtureClient(t, map[string]string{leaguePath: fixture(t, "league.json")})
	got, err := client.Metadata(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if want := (Metadata{League: "MEGA", SeasonIndex: 1, Stage: 0, Week: 1}); got != want {
		t.Fatalf("Metadata = %#v, want %#v", got, want)
	}

	tests := []struct {
		name       string
		metadata   Metadata
		stage      string
		week       int
		title      string
		wantTarget schedule.Target
	}{
		{"second preseason week", got, "preseason", 2, "Pre Season Week 2", schedule.Target{League: "MEGA", SeasonIndex: 1, Stage: "preseason", WeekIndex: 1}},
		{"first regular week", Metadata{League: "MEGA", Stage: 1, Week: 0}, "regular", 1, "Regular Season Week 1", schedule.Target{League: "MEGA", Stage: "regular", WeekIndex: 0}},
		{"wild card", Metadata{League: "MEGA", Stage: 2, Week: 1}, "postseason", 0, "MEGA has advanced to Post Season Wild Card", schedule.Target{League: "MEGA", Stage: "postseason", WeekIndex: 18}},
		{"divisional", Metadata{League: "MEGA", Stage: 2, Week: 2}, "postseason", 0, "MEGA has advanced to Post Season Divisional Round", schedule.Target{League: "MEGA", Stage: "postseason", WeekIndex: 19}},
		{"conference", Metadata{League: "MEGA", Stage: 2, Week: 3}, "postseason", 0, "MEGA has advanced to Post Season Conference Championship", schedule.Target{League: "MEGA", Stage: "postseason", WeekIndex: 20}},
		{"super bowl", Metadata{League: "MEGA", Stage: 2, Week: 5}, "postseason", 0, "MEGA has advanced to Post Season Super Bowl", schedule.Target{League: "MEGA", Stage: "postseason", WeekIndex: 22}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			active, err := tc.metadata.Target()
			if err != nil || active != tc.wantTarget {
				t.Fatalf("metadata target = %+v, %v, want %+v", active, err, tc.wantTarget)
			}
			discord, err := TargetForDiscord(tc.metadata.League, tc.metadata.SeasonIndex, tc.stage, tc.week, tc.title)
			if err != nil || discord != tc.wantTarget {
				t.Fatalf("Discord target = %+v, %v, want %+v", discord, err, tc.wantTarget)
			}
		})
	}
}

func TestTargetMappingRejectsUnknownCoordinates(t *testing.T) {
	for _, metadata := range []Metadata{{League: "MEGA", Stage: 9, Week: 1}, {League: "MEGA", Stage: 2, Week: 4}} {
		if _, err := metadata.Target(); err == nil {
			t.Errorf("accepted active coordinates %+v", metadata)
		}
	}
	for _, title := range []string{"MEGA has advanced to Post Season Pro Bowl", "MEGA has advanced to Post Season Mystery Round"} {
		if _, err := TargetForDiscord("MEGA", 0, "postseason", 0, title); err == nil {
			t.Errorf("accepted unsupported round %q", title)
		}
	}
	if _, err := TargetForDiscord("MEGA", 1, "postseason", 2, "MEGA has advanced to Post Season Wild Card"); err == nil {
		t.Error("accepted conflicting round name and week number")
	}
}

func TestSeasonLoadsEveryPageAndKeepsByeWeeks(t *testing.T) {
	client, calls := fixtureClient(t, seasonPages(t, 1))
	got, err := client.Season(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if got.League != "MEGA" || got.SeasonIndex != 1 || len(got.Weeks) != 22 {
		t.Fatalf("season = %s/%d with %d weeks, want MEGA/1 and 22 weeks", got.League, got.SeasonIndex, len(got.Weeks))
	}
	var total int
	for _, week := range got.Weeks {
		total += len(week.Games)
	}
	if total != 320 {
		t.Fatalf("got %d games, want 320", total)
	}
	week := got.GamesFor(schedule.Target{League: "MEGA", SeasonIndex: 1, Stage: "regular", WeekIndex: 6})
	if len(week) != 13 {
		t.Fatalf("regular week 7 has %d games, want 13", len(week))
	}
	week = got.GamesFor(schedule.Target{League: "MEGA", SeasonIndex: 1, Stage: "preseason", WeekIndex: 3})
	if week == nil || len(week) != 0 {
		t.Fatalf("preseason week 4 = %#v, want a known, empty week", week)
	}
	if want := []string{
		gamesPath + "seasonIndex=1&size=100",
		gamesPath + "page=2&seasonIndex=1&size=100",
		gamesPath + "page=3&seasonIndex=1&size=100",
		gamesPath + "page=4&seasonIndex=1&size=100",
	}; !reflect.DeepEqual(calls(), want) {
		t.Fatalf("requests = %v, want %v", calls(), want)
	}
}

func TestHistoricalSeasonWithoutPreseasonKeepsPlayoffs(t *testing.T) {
	client, _ := fixtureClient(t, seasonPages(t, 0))
	got, err := client.Season(context.Background(), 0)
	if err != nil {
		t.Fatal(err)
	}
	if week := got.GamesFor(schedule.Target{League: "MEGA", Stage: "preseason", WeekIndex: 3}); week != nil {
		t.Fatalf("historical preseason week 4 = %#v, want missing", week)
	}
	if week := got.GamesFor(schedule.Target{League: "MEGA", Stage: "postseason", WeekIndex: 22}); len(week) != 1 || week[0].Away != "Chiefs" || week[0].Home != "Giants" {
		t.Fatalf("historical Super Bowl = %#v, want Chiefs at Giants", week)
	}
}

func TestSeasonKeepsWildCardWhileDivisionalRoundIsForming(t *testing.T) {
	for _, tc := range []struct {
		name     string
		dropGame bool
	}{
		{name: "missing game", dropGame: true},
		{name: "unknown team"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const last = gamesPath + "page=3&seasonIndex=0&size=100"
			pages := seasonPages(t, 0)
			var page struct {
				Count   int               `json:"count"`
				Next    json.RawMessage   `json:"next"`
				Results []json.RawMessage `json:"results"`
			}
			if err := json.Unmarshal([]byte(pages[last]), &page); err != nil {
				t.Fatal(err)
			}
			var results []json.RawMessage
			for _, row := range page.Results {
				var game apiGame
				if err := json.Unmarshal(row, &game); err != nil {
					t.Fatal(err)
				}
				if *game.Week > 19 {
					continue
				}
				if game.PK == 41541683 { // Jets at Chiefs in the Divisional Round.
					if tc.dropGame {
						continue
					}
					row = json.RawMessage(strings.Replace(string(row), `"teamName":"Jets"`, `"teamName":"TBD"`, 1))
				}
				results = append(results, row)
			}
			wantCount := page.Count - len(page.Results) + len(results)
			for path, body := range pages {
				pages[path] = strings.Replace(body, `"count": 285`, fmt.Sprintf(`"count": %d`, wantCount), 1)
			}
			page.Count = wantCount
			page.Results = results
			body, err := json.Marshal(page)
			if err != nil {
				t.Fatal(err)
			}
			pages[last] = string(body)
			client, _ := fixtureClient(t, pages)
			got, err := client.Season(context.Background(), 0)
			if err != nil {
				t.Fatal(err)
			}
			if wildCard := got.GamesFor(schedule.Target{League: "MEGA", Stage: "postseason", WeekIndex: 18}); len(wildCard) != 6 {
				t.Fatalf("Wild Card has %d games, want 6", len(wildCard))
			}
			if divisional := got.GamesFor(schedule.Target{League: "MEGA", Stage: "postseason", WeekIndex: 19}); divisional != nil {
				t.Fatalf("Divisional Round = %#v, want missing until all four matchups are formed", divisional)
			}
		})
	}
}

func TestSeasonRejectsIncompleteOrMisdirectedPages(t *testing.T) {
	const first = gamesPath + "seasonIndex=1&size=100"
	const last = gamesPath + "page=4&seasonIndex=1&size=100"
	const secondPage = "https://neonsportz.com/api/leagues/MEGA/games/?page=2&seasonIndex=1&size=100"
	for _, tc := range []struct {
		name string
		path string
		edit func(string) string
	}{
		{"missing next page", first, func(body string) string { return strings.Replace(body, `"`+secondPage+`"`, `null`, 1) }},
		{"external pagination host", first, func(body string) string {
			return strings.Replace(body, secondPage, strings.Replace(secondPage, "neonsportz.com", "elsewhere.invalid", 1), 1)
		}},
		{"changed pagination path", first, func(body string) string {
			return strings.Replace(body, secondPage, strings.Replace(secondPage, "/MEGA/", "/OTHER/", 1), 1)
		}},
		{"changed season filter", first, func(body string) string {
			return strings.Replace(body, secondPage, strings.Replace(secondPage, "seasonIndex=1", "seasonIndex=0", 1), 1)
		}},
		{"skipped page", first, func(body string) string {
			return strings.Replace(body, secondPage, strings.Replace(secondPage, "page=2", "page=3", 1), 1)
		}},
		{"last-page game missing", last, dropGame},
		{"changed page count", last, func(body string) string { return strings.Replace(body, `"count": 320`, `"count": 319`, 1) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pages := seasonPages(t, 1)
			pages[tc.path] = tc.edit(pages[tc.path])
			client, _ := fixtureClient(t, pages)
			got, err := client.Season(context.Background(), 1)
			if !errors.Is(err, ErrIncomplete) || len(got.Weeks) != 0 {
				t.Fatalf("Season = %#v, %v, want no partial season and ErrIncomplete", got, err)
			}
		})
	}
}

func TestSeasonRejectsMissingRegularGameEvenWhenCountMatches(t *testing.T) {
	pages := seasonPages(t, 1)
	for path, page := range pages {
		pages[path] = strings.Replace(page, `"count": 320`, `"count": 319`, 1)
	}
	const first = gamesPath + "seasonIndex=1&size=100"
	pages[first] = dropGame(pages[first])
	client, _ := fixtureClient(t, pages)
	if got, err := client.Season(context.Background(), 1); !errors.Is(err, ErrIncomplete) || len(got.Weeks) != 0 {
		t.Fatalf("Season = %#v, %v, want no partial season and ErrIncomplete", got, err)
	}
}

func TestWeekUsesExactAPIStageAndWeek(t *testing.T) {
	for _, tc := range []struct {
		name   string
		target schedule.Target
		query  string
		count  int
	}{
		{"preseason-week2", schedule.Target{League: "MEGA", SeasonIndex: 1, Stage: "preseason", WeekIndex: 1}, "seasonIndex=1&size=100&stageIndex=0&weekIndex=1", 16},
		{"regular-week7", schedule.Target{League: "MEGA", SeasonIndex: 1, Stage: "regular", WeekIndex: 6}, "seasonIndex=1&size=100&stageIndex=1&weekIndex=6", 13},
		{"super-bowl", schedule.Target{League: "MEGA", Stage: "postseason", WeekIndex: 22}, "seasonIndex=0&size=100&stageIndex=1&weekIndex=22", 1},
		{"preseason-week4", schedule.Target{League: "MEGA", SeasonIndex: 1, Stage: "preseason", WeekIndex: 3}, "seasonIndex=1&size=100&stageIndex=0&weekIndex=3", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, _ := fixtureClient(t, map[string]string{gamesPath + tc.query: fixture(t, tc.name+".json")})
			got, err := client.Week(context.Background(), tc.target)
			if err != nil || got == nil || len(got) != tc.count {
				t.Fatalf("Week = %#v, %v, want %d games", got, err, tc.count)
			}
			if tc.name == "super-bowl" && (got[0].GameID != 43547111 || got[0].Away != "Chiefs" || got[0].Home != "Giants") {
				t.Fatalf("Super Bowl = %#v, want Chiefs at Giants with public pk", got[0])
			}
		})
	}
}

func TestWeekRejectsConflictsAndIncompletePlayoffs(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(string) string
	}{
		{"wrong stage", func(body string) string { return strings.Replace(body, `"stageIndex":1`, `"stageIndex":0`, 1) }},
		{"wrong week", func(body string) string { return strings.Replace(body, `"weekIndex":18`, `"weekIndex":19`, 1) }},
		{"wrong season", func(body string) string { return strings.Replace(body, `"seasonIndex":0`, `"seasonIndex":1`, 1) }},
		{"missing season", func(body string) string { return strings.Replace(body, `"seasonIndex":0,`, ``, 1) }},
		{"team conflict", func(body string) string {
			return strings.Replace(body, `"teamName":"Jets"`, `"teamName":"Packers"`, 1)
		}},
		{"missing team", func(body string) string {
			return strings.Replace(body, `"teamName":"Jets","displayName":"Jets"`, `"teamName":"","displayName":""`, 1)
		}},
		{"empty round", func(string) string { return `{"count":0,"next":null,"results":[]}` }},
		{"partial round", func(body string) string { return strings.Replace(dropGame(body), `"count": 6`, `"count": 5`, 1) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, _ := fixtureClient(t, map[string]string{gamesPath + "seasonIndex=0&size=100&stageIndex=1&weekIndex=18": tc.edit(fixture(t, "wild-card.json"))})
			got, err := client.Week(context.Background(), schedule.Target{League: "MEGA", Stage: "postseason", WeekIndex: 18})
			if !errors.Is(err, ErrIncomplete) || got != nil {
				t.Fatalf("Week = %#v, %v, want no partial week and ErrIncomplete", got, err)
			}
		})
	}
}

func TestWeekRejectsPartialPreseasonEvenWhenPageCountMatches(t *testing.T) {
	const query = gamesPath + "seasonIndex=1&size=100&stageIndex=0&weekIndex=1"
	body := strings.Replace(dropGame(fixture(t, "preseason-week2.json")), `"count": 16`, `"count": 15`, 1)
	client, _ := fixtureClient(t, map[string]string{query: body})
	got, err := client.Week(context.Background(), schedule.Target{League: "MEGA", SeasonIndex: 1, Stage: "preseason", WeekIndex: 1})
	if !errors.Is(err, ErrIncomplete) || got != nil {
		t.Fatalf("Week = %#v, %v, want no partial week and ErrIncomplete", got, err)
	}
}

func TestWeekExcludesSupersededGames(t *testing.T) {
	base := fixture(t, "super-bowl.json")
	var page struct {
		Count    int               `json:"count"`
		Next     *string           `json:"next"`
		Previous *string           `json:"previous"`
		Results  []json.RawMessage `json:"results"`
	}
	if err := json.Unmarshal([]byte(base), &page); err != nil {
		t.Fatal(err)
	}
	var obsolete map[string]any
	if err := json.Unmarshal(page.Results[0], &obsolete); err != nil {
		t.Fatal(err)
	}
	obsolete["pk"] = 1
	obsolete["is_superseded"] = true
	raw, err := json.Marshal(obsolete)
	if err != nil {
		t.Fatal(err)
	}
	page.Results = append(page.Results, raw)
	page.Count++
	body, err := json.Marshal(page)
	if err != nil {
		t.Fatal(err)
	}
	client, _ := fixtureClient(t, map[string]string{gamesPath + "seasonIndex=0&size=100&stageIndex=1&weekIndex=22": string(body)})
	got, err := client.Week(context.Background(), schedule.Target{League: "MEGA", Stage: "postseason", WeekIndex: 22})
	if err != nil || len(got) != 1 || got[0].GameID == 1 {
		t.Fatalf("Week = %#v, %v, want the one active game", got, err)
	}
}

func fixtureClient(t *testing.T, responses map[string]string) (*Client, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var requests []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests = append(requests, r.URL.RequestURI())
		mu.Unlock()
		body, ok := responses[r.URL.RequestURI()]
		if !ok || r.Method != http.MethodGet {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.RequestURI())
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, strings.ReplaceAll(body, "https://neonsportz.com", "http://"+r.Host))
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(server.URL, "MEGA", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	return client, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), requests...)
	}
}

func seasonPages(t *testing.T, season int) map[string]string {
	t.Helper()
	count := 4
	if season == 0 {
		count = 3
	}
	pages := make(map[string]string, count)
	for page := 1; page <= count; page++ {
		query := fmt.Sprintf("seasonIndex=%d&size=100", season)
		if page > 1 {
			query = fmt.Sprintf("page=%d&%s", page, query)
		}
		pages[gamesPath+query] = fixture(t, fmt.Sprintf("season%d-%d.json", season, page))
	}
	return pages
}

func fixture(t *testing.T, filename string) string {
	t.Helper()
	body, err := os.ReadFile("testdata/" + filename)
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

func dropGame(body string) string {
	lines := strings.Split(body, "\n")
	return strings.Join(append(lines[:1], lines[2:]...), "\n")
}
