// Package neon reads and validates public NeonSportz schedules.
package neon

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/colzphml/mega_games/internal/common/schedule"
)

const (
	pageSize       = 100
	maxPages       = 100
	maxBodyBytes   = 8 << 20
	requestTimeout = 15 * time.Second
)

var ErrIncomplete = errors.New("incomplete NeonSportz schedule")

type Client struct {
	league    string
	leagueURL url.URL
	http      http.Client
}

func NewClient(baseURL, league string, client *http.Client) (*Client, error) {
	u, err := url.Parse(baseURL)
	if err != nil || u.Hostname() == "" || (u.Scheme != "https" && u.Scheme != "http") || u.User != nil ||
		u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || (u.EscapedPath() != "" && u.EscapedPath() != "/") {
		return nil, errors.New("invalid NeonSportz base URL")
	}
	if err := (schedule.Target{League: league, Stage: schedule.StageRegular}).Validate(); err != nil {
		return nil, err
	}
	u.Path = "/api/leagues/" + league + "/"
	u.RawPath = ""
	if client == nil {
		client = http.DefaultClient
	}
	httpClient := *client
	if httpClient.Timeout <= 0 || httpClient.Timeout > requestTimeout {
		httpClient.Timeout = requestTimeout
	}
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Client{league: league, leagueURL: *u, http: httpClient}, nil
}

type Metadata struct {
	League      string
	SeasonIndex int
	Stage       int
	Week        int
}

func (c *Client) Metadata(ctx context.Context) (Metadata, error) {
	var payload struct {
		League string `json:"abbrev"`
		Season *int   `json:"season"`
		Stage  *int   `json:"stage"`
		Week   *int   `json:"week"`
	}
	if err := c.get(ctx, &c.leagueURL, &payload); err != nil {
		return Metadata{}, err
	}
	if !strings.EqualFold(payload.League, c.league) || payload.Season == nil || payload.Stage == nil || payload.Week == nil ||
		*payload.Season < 0 || *payload.Stage < 0 || *payload.Week < 0 {
		return Metadata{}, errors.New("invalid NeonSportz league metadata")
	}
	return Metadata{League: c.league, SeasonIndex: *payload.Season, Stage: *payload.Stage, Week: *payload.Week}, nil
}

func (m Metadata) Target() (schedule.Target, error) {
	target := schedule.Target{League: m.League, SeasonIndex: m.SeasonIndex, WeekIndex: m.Week}
	switch m.Stage {
	case 0:
		target.Stage = schedule.StagePreseason
	case 1:
		target.Stage = schedule.StageRegular
	case 2:
		target.Stage = schedule.StagePostseason
		index, err := playoffIndex(m.Week)
		if err != nil {
			return schedule.Target{}, err
		}
		target.WeekIndex = index
	}
	if err := target.Validate(); err != nil {
		return schedule.Target{}, err
	}
	return target, nil
}

func TargetForDiscord(league string, seasonIndex int, stage string, week int, title string) (schedule.Target, error) {
	target := schedule.Target{League: league, SeasonIndex: seasonIndex, Stage: stage, WeekIndex: week - 1}
	if stage == schedule.StagePostseason {
		namedWeek := playoffWeekFromTitle(title)
		if namedWeek != 0 {
			if week != 0 && namedWeek != week {
				return schedule.Target{}, errors.New("Discord title and postseason week disagree")
			}
			week = namedWeek
		}
		index, err := playoffIndex(week)
		if err != nil {
			return schedule.Target{}, err
		}
		target.WeekIndex = index
	}
	if err := target.Validate(); err != nil {
		return schedule.Target{}, err
	}
	return target, nil
}

func playoffIndex(week int) (int, error) {
	switch week {
	case 1, 2, 3, 5:
		return week + 17, nil
	default:
		return 0, errors.New("unknown NeonSportz playoff round")
	}
}

func playoffWeekFromTitle(title string) int {
	label := strings.ToLower(title)
	if _, suffix, ok := strings.Cut(label, "post season"); ok {
		label = suffix
	} else if _, suffix, ok := strings.Cut(label, "postseason"); ok {
		label = suffix
	}
	label = strings.Join(strings.Fields(strings.ReplaceAll(label, "-", " ")), " ")
	switch {
	case strings.HasPrefix(label, "wild card"), strings.HasPrefix(label, "wildcard"):
		return 1
	case strings.HasPrefix(label, "divisional"):
		return 2
	case strings.HasPrefix(label, "conference"):
		return 3
	case strings.HasPrefix(label, "super bowl"), strings.HasPrefix(label, "superbowl"):
		return 5
	default:
		return 0
	}
}

type Season struct {
	League      string
	SeasonIndex int
	Weeks       []Week
}

type Week struct {
	Stage     string
	WeekIndex int
	Games     []schedule.Game
}

// GamesFor returns nil for a missing week and an empty slice for the empty fourth preseason week.
func (s Season) GamesFor(target schedule.Target) []schedule.Game {
	if target.League == s.League && target.SeasonIndex == s.SeasonIndex {
		for _, week := range s.Weeks {
			if week.Stage == target.Stage && week.WeekIndex == target.WeekIndex {
				return week.Games
			}
		}
	}
	return nil
}

func (c *Client) Season(ctx context.Context, seasonIndex int) (Season, error) {
	if seasonIndex < 0 {
		return Season{}, errors.New("invalid NeonSportz season index")
	}
	rows, err := c.readGames(ctx, seasonIndex, nil)
	if err != nil {
		return Season{}, err
	}
	groups := make(map[schedule.Target][]schedule.Game)
	for _, row := range rows {
		target, err := row.target(c.league, seasonIndex)
		if err != nil {
			return Season{}, err
		}
		groups[target] = append(groups[target], row.game())
	}
	if err := validateSeason(groups); err != nil {
		return Season{}, err
	}
	weeks := make([]Week, 0, len(groups)+1)
	for target, games := range groups {
		weeks = append(weeks, Week{Stage: target.Stage, WeekIndex: target.WeekIndex, Games: games})
		if target.Stage == schedule.StagePreseason && target.WeekIndex == 2 {
			weeks = append(weeks, Week{Stage: schedule.StagePreseason, WeekIndex: 3, Games: []schedule.Game{}})
		}
	}
	slices.SortFunc(weeks, func(a, b Week) int {
		if order := stageOrder(a.Stage) - stageOrder(b.Stage); order != 0 {
			return order
		}
		return a.WeekIndex - b.WeekIndex
	})
	return Season{League: c.league, SeasonIndex: seasonIndex, Weeks: weeks}, nil
}

func stageOrder(stage string) int {
	switch stage {
	case schedule.StagePreseason:
		return 0
	case schedule.StageRegular:
		return 1
	default:
		return 2
	}
}

func (c *Client) Week(ctx context.Context, target schedule.Target) ([]schedule.Game, error) {
	if err := target.Validate(); err != nil {
		return nil, err
	}
	if target.League != c.league {
		return nil, errors.New("week target is for another league")
	}
	rows, err := c.readGames(ctx, target.SeasonIndex, &target)
	if err != nil {
		return nil, err
	}
	games := make([]schedule.Game, 0, len(rows))
	for _, row := range rows {
		games = append(games, row.game())
	}
	if err := validateWeek(target, games); err != nil {
		return nil, err
	}
	return games, nil
}

type apiTeam struct {
	TeamName    string `json:"teamName"`
	DisplayName string `json:"displayName"`
}

func (t apiTeam) name() string {
	if strings.TrimSpace(t.TeamName) != "" {
		return t.TeamName
	}
	return t.DisplayName
}

type apiGame struct {
	PK           int64   `json:"pk"`
	Home         apiTeam `json:"homeTeam"`
	Away         apiTeam `json:"awayTeam"`
	Season       *int    `json:"seasonIndex"`
	Stage        *int    `json:"stageIndex"`
	Week         *int    `json:"weekIndex"`
	IsSuperseded bool    `json:"is_superseded"`
}

func (g apiGame) game() schedule.Game {
	return schedule.Game{GameID: g.PK, Away: g.Away.name(), Home: g.Home.name()}
}

func (g apiGame) target(league string, seasonIndex int) (schedule.Target, error) {
	target := schedule.Target{League: league, SeasonIndex: seasonIndex, WeekIndex: *g.Week}
	switch *g.Stage {
	case 0:
		target.Stage = schedule.StagePreseason
	case 1:
		target.Stage = schedule.StageRegular
		if target.WeekIndex >= 18 {
			target.Stage = schedule.StagePostseason
		}
	}
	if err := target.Validate(); err != nil {
		return schedule.Target{}, fmt.Errorf("%w: invalid game stage or week", ErrIncomplete)
	}
	return target, nil
}

type apiPage struct {
	Count   *int            `json:"count"`
	Next    json.RawMessage `json:"next"`
	Results []apiGame       `json:"results"`
}

func (c *Client) readGames(ctx context.Context, seasonIndex int, target *schedule.Target) ([]apiGame, error) {
	endpoint := c.leagueURL
	endpoint.Path += "games/"
	filters := url.Values{"seasonIndex": {strconv.Itoa(seasonIndex)}, "size": {strconv.Itoa(pageSize)}}
	stage := 1
	if target != nil {
		if target.Stage == schedule.StagePreseason {
			stage = 0
		}
		filters.Set("stageIndex", strconv.Itoa(stage))
		filters.Set("weekIndex", strconv.Itoa(target.WeekIndex))
	}
	endpoint.RawQuery = filters.Encode()
	next := &endpoint
	var rows []apiGame
	count, total := 0, 0
	seen := make(map[int64]bool)
	for pageNumber := 1; pageNumber <= maxPages; pageNumber++ {
		var page apiPage
		if err := c.get(ctx, next, &page); err != nil {
			return nil, err
		}
		if page.Count == nil || *page.Count < 0 || *page.Count > maxPages*pageSize || page.Results == nil || len(page.Results) > pageSize {
			return nil, fmt.Errorf("%w: invalid game page", ErrIncomplete)
		}
		if pageNumber == 1 {
			count = *page.Count
		}
		total += len(page.Results)
		if *page.Count != count || total > count || (pageNumber > 1 && len(page.Results) == 0) {
			return nil, fmt.Errorf("%w: invalid pagination count", ErrIncomplete)
		}
		for _, row := range page.Results {
			if row.PK <= 0 || seen[row.PK] || row.Season == nil || row.Stage == nil || row.Week == nil || *row.Season != seasonIndex {
				return nil, fmt.Errorf("%w: missing, duplicate or unscoped game", ErrIncomplete)
			}
			if target != nil && (*row.Stage != stage || *row.Week != target.WeekIndex) {
				return nil, fmt.Errorf("%w: game belongs to another week", ErrIncomplete)
			}
			seen[row.PK] = true
			if !row.IsSuperseded {
				rows = append(rows, row)
			}
		}
		if string(page.Next) == "null" {
			if total != count {
				return nil, fmt.Errorf("%w: last page did not reach the advertised count", ErrIncomplete)
			}
			slices.SortFunc(rows, func(a, b apiGame) int { return cmp.Compare(a.PK, b.PK) })
			return rows, nil
		}
		if total >= count || len(page.Results) == 0 {
			return nil, fmt.Errorf("%w: unexpected continuation", ErrIncomplete)
		}
		var href string
		if err := json.Unmarshal(page.Next, &href); err != nil || href == "" {
			return nil, fmt.Errorf("%w: missing or invalid next page", ErrIncomplete)
		}
		continuation, err := nextGamePage(&endpoint, href, pageNumber+1)
		if err != nil {
			return nil, err
		}
		next = continuation
	}
	return nil, fmt.Errorf("%w: exceeded the pagination limit", ErrIncomplete)
}

func nextGamePage(endpoint *url.URL, href string, expectedPage int) (*url.URL, error) {
	next, err := endpoint.Parse(href)
	if err != nil || next.Scheme != endpoint.Scheme || !strings.EqualFold(next.Host, endpoint.Host) ||
		next.User != nil || next.Fragment != "" || next.EscapedPath() != endpoint.EscapedPath() {
		return nil, fmt.Errorf("%w: invalid pagination destination", ErrIncomplete)
	}
	query, err := url.ParseQuery(next.RawQuery)
	pages := query["page"]
	if err != nil || len(pages) != 1 || pages[0] != strconv.Itoa(expectedPage) {
		return nil, fmt.Errorf("%w: invalid pagination sequence", ErrIncomplete)
	}
	query.Del("page")
	if query.Encode() != endpoint.RawQuery {
		return nil, fmt.Errorf("%w: pagination changed the game filters", ErrIncomplete)
	}
	return next, nil
}

func validateWeek(target schedule.Target, games []schedule.Game) error {
	if err := schedule.ValidateWeekGames(target, games); err != nil {
		return fmt.Errorf("%w: %w", ErrIncomplete, err)
	}
	return nil
}

// validateSeason checks the preseason and regular schedule and removes postseason rounds that are still forming.
func validateSeason(groups map[schedule.Target][]schedule.Game) error {
	var preseasonGames, regularGames, regularWeeks int
	preseasonTeams := make(map[string]int)
	regularTeams := make(map[string]int)
	for target, games := range groups {
		if target.Stage == schedule.StagePostseason {
			continue
		}
		if err := validateWeek(target, games); err != nil {
			return err
		}
		switch target.Stage {
		case schedule.StagePreseason:
			preseasonGames += len(games)
			countTeams(preseasonTeams, games)
		case schedule.StageRegular:
			regularGames += len(games)
			regularWeeks++
			countTeams(regularTeams, games)
		}
	}
	if preseasonGames == 0 && regularGames == 0 {
		return fmt.Errorf("%w: no preseason or regular schedule", ErrIncomplete)
	}
	if preseasonGames > 0 && (preseasonGames != 48 || !completeRoster(preseasonTeams, 3)) {
		return fmt.Errorf("%w: preseason must have 48 games across 32 teams", ErrIncomplete)
	}
	if regularGames > 0 && (regularGames != 272 || regularWeeks != 18 || !completeRoster(regularTeams, 17)) {
		return fmt.Errorf("%w: regular schedule must have 272 games across 18 weeks and 32 teams", ErrIncomplete)
	}
	roster := regularTeams
	if len(roster) == 0 {
		roster = preseasonTeams
	}
	for team := range preseasonTeams {
		if roster[team] == 0 {
			return fmt.Errorf("%w: inconsistent team names between stages", ErrIncomplete)
		}
	}
	for target, games := range groups {
		if target.Stage != schedule.StagePostseason {
			continue
		}
		if validateWeek(target, games) != nil || slices.ContainsFunc(games, func(game schedule.Game) bool {
			return roster[game.Away] == 0 || roster[game.Home] == 0
		}) {
			delete(groups, target)
		}
	}
	return nil
}

func countTeams(counts map[string]int, games []schedule.Game) {
	for _, game := range games {
		counts[game.Away]++
		counts[game.Home]++
	}
}

func completeRoster(teams map[string]int, gamesPerTeam int) bool {
	if len(teams) != 32 {
		return false
	}
	for _, count := range teams {
		if count != gamesPerTeam {
			return false
		}
	}
	return true
}

func (c *Client) get(ctx context.Context, endpoint *url.URL, payload any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return errors.New("invalid NeonSportz request")
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		var urlError *url.Error
		if errors.As(err, &urlError) {
			err = urlError.Err
		}
		return fmt.Errorf("NeonSportz request failed: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("NeonSportz returned HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes+1))
	if err != nil {
		return fmt.Errorf("read NeonSportz response: %w", err)
	}
	if len(body) > maxBodyBytes {
		return errors.New("NeonSportz response exceeded the size limit")
	}
	if err := json.Unmarshal(body, payload); err != nil {
		return fmt.Errorf("decode NeonSportz response: %w", err)
	}
	return nil
}
