// Package schedule defines the Kafka contracts for schedule verification.
package schedule

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
)

const (
	Version       = 1
	TypeConfirmed = "schedule.confirmed"
	TypeRecheck   = "schedule.recheck"

	StagePreseason  = "preseason"
	StageRegular    = "regular"
	StagePostseason = "postseason"
)

var leagueSlug = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)

type Target struct {
	League      string `json:"league"`
	SeasonIndex int    `json:"season_index"`
	Stage       string `json:"stage"`
	WeekIndex   int    `json:"week_index"`
}

func (t Target) Validate() error {
	if !leagueSlug.MatchString(t.League) || t.SeasonIndex < 0 {
		return errors.New("invalid schedule league or season")
	}
	switch t.Stage {
	case StagePreseason:
		if t.WeekIndex >= 0 && t.WeekIndex <= 3 {
			return nil
		}
	case StageRegular:
		if t.WeekIndex >= 0 && t.WeekIndex <= 17 {
			return nil
		}
	case StagePostseason:
		switch t.WeekIndex {
		case 18, 19, 20, 22:
			return nil
		}
	}
	return errors.New("invalid schedule stage or week")
}

// UnmarshalJSON requires the zero-based coordinates to be present in JSON.
func (t *Target) UnmarshalJSON(data []byte) error {
	var wire struct {
		League      string `json:"league"`
		SeasonIndex *int   `json:"season_index"`
		Stage       string `json:"stage"`
		WeekIndex   *int   `json:"week_index"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	if wire.SeasonIndex == nil || wire.WeekIndex == nil {
		return errors.New("missing target season or week index")
	}
	*t = Target{League: wire.League, SeasonIndex: *wire.SeasonIndex, Stage: wire.Stage, WeekIndex: *wire.WeekIndex}
	return nil
}

type Game struct {
	GameID int64  `json:"game_id"`
	Away   string `json:"away"`
	Home   string `json:"home"`
}

type Confirmed struct {
	Version   int       `json:"version"`
	Type      string    `json:"type"`
	SourceID  string    `json:"source_id"`
	Title     string    `json:"title"`
	Target    Target    `json:"target"`
	CheckedAt time.Time `json:"checked_at"`
	Games     []Game    `json:"games"`
}

type Recheck struct {
	Version   int       `json:"version"`
	Type      string    `json:"type"`
	SourceID  string    `json:"source_id"`
	Title     string    `json:"title"`
	Target    Target    `json:"target"`
	CheckedAt time.Time `json:"checked_at"`
}

func (c Confirmed) Recheck() Recheck {
	return Recheck{
		Version:   Version,
		Type:      TypeRecheck,
		SourceID:  c.SourceID,
		Title:     c.Title,
		Target:    c.Target,
		CheckedAt: c.CheckedAt.UTC(),
	}
}

// Request has legacy Discord coordinates or a pinned target from a recheck.
type Request struct {
	SourceID string
	Title    string
	Stage    string
	Week     int
	Recheck  *Recheck
}

func DecodeRequest(key, data []byte) (Request, error) {
	var fields struct {
		Type    json.RawMessage `json:"type"`
		Version json.RawMessage `json:"version"`
		Games   json.RawMessage `json:"games"`
	}
	if err := json.Unmarshal(data, &fields); err != nil {
		return Request{}, fmt.Errorf("decode schedule request: %w", err)
	}
	if fields.Type != nil || fields.Version != nil {
		var event Recheck
		if err := json.Unmarshal(data, &event); err != nil {
			return Request{}, fmt.Errorf("decode schedule recheck: %w", err)
		}
		if err := validateEvent(key, event.Version, event.Type, TypeRecheck, event.SourceID, event.Title, event.CheckedAt, event.Target); err != nil {
			return Request{}, err
		}
		if fields.Games != nil {
			return Request{}, errors.New("schedule recheck contains games")
		}
		event.CheckedAt = event.CheckedAt.UTC()
		return Request{SourceID: event.SourceID, Title: event.Title, Recheck: &event}, nil
	}

	var legacy struct {
		Stage string `json:"season"`
		Week  *int   `json:"week"`
		Title string `json:"title"`
	}
	if err := json.Unmarshal(data, &legacy); err != nil {
		return Request{}, fmt.Errorf("decode legacy week: %w", err)
	}
	if legacy.Week == nil || !validLegacyWeek(legacy.Stage, *legacy.Week) {
		return Request{}, errors.New("invalid legacy stage or week")
	}
	if strings.TrimSpace(legacy.Title) == "" && *legacy.Week > 0 {
		var stageTitle string
		switch legacy.Stage {
		case StagePreseason:
			stageTitle = "Pre Season"
		case StageRegular:
			stageTitle = "Regular Season"
		case StagePostseason:
			stageTitle = "Post Season"
		}
		legacy.Title = fmt.Sprintf("MEGA has advanced to %s Week %d", stageTitle, *legacy.Week)
	}
	if err := validateSource(key, string(key), legacy.Title); err != nil {
		return Request{}, err
	}
	return Request{SourceID: string(key), Title: legacy.Title, Stage: legacy.Stage, Week: *legacy.Week}, nil
}

func validLegacyWeek(stage string, week int) bool {
	switch stage {
	case StagePreseason:
		return week >= 1 && week <= 4
	case StageRegular:
		return week >= 1 && week <= 18
	case StagePostseason:
		return week == 0 || week == 1 || week == 2 || week == 3 || week == 5
	default:
		return false
	}
}

func DecodeConfirmed(key, data []byte) (Confirmed, error) {
	var event Confirmed
	if err := json.Unmarshal(data, &event); err != nil {
		return Confirmed{}, fmt.Errorf("decode confirmed schedule: %w", err)
	}
	if err := validateEvent(key, event.Version, event.Type, TypeConfirmed, event.SourceID, event.Title, event.CheckedAt, event.Target); err != nil {
		return Confirmed{}, err
	}
	if event.Games == nil {
		return Confirmed{}, errors.New("confirmed schedule requires a games array")
	}
	if err := ValidateWeekGames(event.Target, event.Games); err != nil {
		return Confirmed{}, err
	}
	event.CheckedAt = event.CheckedAt.UTC()
	return event, nil
}

func validateEvent(key []byte, version int, kind, expectedKind, sourceID, title string, checkedAt time.Time, target Target) error {
	if version != Version || kind != expectedKind {
		return errors.New("invalid schedule event type or version")
	}
	if err := validateSource(key, sourceID, title); err != nil {
		return err
	}
	if checkedAt.IsZero() {
		return errors.New("schedule event requires a checked_at timestamp")
	}
	return target.Validate()
}

func validateSource(key []byte, sourceID, title string) error {
	if strings.TrimSpace(sourceID) == "" || string(key) != sourceID || strings.TrimSpace(title) == "" {
		return errors.New("schedule event requires matching key, source_id and a title")
	}
	return nil
}

// ValidateWeekGames checks the game count and uniqueness for a validated target.
func ValidateWeekGames(target Target, games []Game) error {
	count := len(games)
	validCount := false
	switch target.Stage {
	case StagePreseason:
		if target.WeekIndex == 3 {
			validCount = count == 0
		} else {
			validCount = count == 16
		}
	case StageRegular:
		validCount = count >= 1 && count <= 16
	case StagePostseason:
		switch target.WeekIndex {
		case 18:
			validCount = count == 6
		case 19:
			validCount = count == 4
		case 20:
			validCount = count == 2
		case 22:
			validCount = count == 1
		}
	}
	if !validCount {
		return fmt.Errorf("invalid number of games for %s week index %d: got %d", target.Stage, target.WeekIndex, count)
	}

	ids := make(map[int64]bool, len(games))
	teams := make(map[string]bool, 2*len(games))
	for _, game := range games {
		if game.GameID <= 0 || ids[game.GameID] {
			return errors.New("schedule contains a missing or duplicate game id")
		}
		ids[game.GameID] = true
		for _, team := range []string{game.Away, game.Home} {
			name := strings.ToLower(team)
			if name == "" || strings.TrimSpace(name) != name || teams[name] {
				return errors.New("schedule contains a missing or duplicate team name")
			}
			teams[name] = true
		}
	}
	return nil
}
