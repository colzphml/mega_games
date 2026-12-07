package runner

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/colzphml/mega_games/internal/common/schedule"
	"github.com/colzphml/mega_games/schedule_sync/internal/neon"
	"github.com/colzphml/mega_games/schedule_sync/internal/store"
)

type result int

const (
	wait result = iota
	waitForWeek
	outdated
	ready
)

func resolveTarget(request schedule.Request, pinned *schedule.Target, metadata neon.Metadata) (schedule.Target, result, error) {
	if pinned != nil {
		switch {
		case metadata.League != pinned.League, metadata.SeasonIndex > pinned.SeasonIndex:
			return *pinned, outdated, nil
		case metadata.SeasonIndex < pinned.SeasonIndex:
			return *pinned, wait, nil
		}
	}
	active, err := metadata.Target()
	if err != nil {
		return schedule.Target{}, wait, err
	}
	var target schedule.Target
	if pinned != nil {
		target = *pinned
	} else {
		target, err = neon.TargetForDiscord(active.League, active.SeasonIndex, request.Stage, request.Week, request.Title)
		if err != nil {
			return schedule.Target{}, wait, err
		}
	}

	if target == active {
		return target, ready, nil
	}
	if target.Stage != active.Stage {
		// An unpinned Discord event can arrive before NeonSportz changes seasons.
		if pinned != nil && stageOrder(target.Stage) < stageOrder(active.Stage) {
			return target, outdated, nil
		}
		return target, wait, nil
	}
	if target.WeekIndex < active.WeekIndex {
		return target, outdated, nil
	}
	return target, waitForWeek, nil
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

func (r *Runner) verify(ctx context.Context, job store.Job) (neon.Season, schedule.Confirmed, result, error) {
	event := schedule.Confirmed{
		Version: schedule.Version, Type: schedule.TypeConfirmed, SourceID: job.Request.SourceID, Title: job.Request.Title,
	}
	if job.Pinned != nil {
		event.Target = *job.Pinned
	} else if !isCurrentSource(job.Request.SourceID, job.KafkaTime, time.Now()) {
		return neon.Season{}, event, outdated, errors.New("Discord event exceeded its maximum age before season was identified")
	}
	metadata, err := r.source.Metadata(ctx)
	if err != nil {
		return neon.Season{}, event, wait, err
	}
	target, state, err := resolveTarget(job.Request, job.Pinned, metadata)
	if err != nil {
		return neon.Season{}, event, wait, err
	}
	event.Target = target
	if job.Pinned == nil && (state == ready || state == waitForWeek) {
		if err := r.store.Pin(ctx, job, target); err != nil {
			return neon.Season{}, event, wait, fmt.Errorf("pin schedule target: %w", err)
		}
	}
	if state != ready {
		return neon.Season{}, event, state, errors.New("Discord target differs from active NeonSportz week")
	}

	season, games, err := r.matchWeek(ctx, target)
	if err != nil {
		return neon.Season{}, event, wait, err
	}
	latest, err := r.source.Metadata(ctx)
	if err != nil {
		return neon.Season{}, event, wait, err
	}
	_, state, err = resolveTarget(job.Request, &target, latest)
	if err != nil {
		return neon.Season{}, event, wait, err
	}
	if state != ready {
		return neon.Season{}, event, state, errors.New("active NeonSportz week changed during verification")
	}

	event.CheckedAt = time.Now().UTC()
	if job.RecheckOf != "" {
		prior, err := time.Parse(time.RFC3339Nano, job.RecheckOf)
		if err != nil || !event.CheckedAt.After(prior) {
			return neon.Season{}, event, wait, errors.New("new check time must follow the prior confirmation")
		}
	}
	event.Games = games
	return season, event, ready, nil
}

func (r *Runner) matchWeek(ctx context.Context, target schedule.Target) (neon.Season, []schedule.Game, error) {
	for range 2 {
		season, err := r.source.Season(ctx, target.SeasonIndex)
		if err != nil {
			return neon.Season{}, nil, err
		}
		if season.League != target.League || season.SeasonIndex != target.SeasonIndex {
			return neon.Season{}, nil, errors.New("season snapshot differs from pinned target")
		}
		games, err := r.source.Week(ctx, target)
		if err != nil {
			return neon.Season{}, nil, err
		}
		seasonGames := season.GamesFor(target)
		if games == nil || seasonGames == nil {
			continue
		}
		games = sortedGames(games)
		if slices.Equal(sortedGames(seasonGames), games) {
			return season, games, nil
		}
	}
	return neon.Season{}, nil, errors.New("week pairs differ between season and week queries")
}

func sortedGames(games []schedule.Game) []schedule.Game {
	sorted := append(make([]schedule.Game, 0, len(games)), games...)
	slices.SortFunc(sorted, func(a, b schedule.Game) int { return cmp.Compare(a.GameID, b.GameID) })
	return sorted
}
