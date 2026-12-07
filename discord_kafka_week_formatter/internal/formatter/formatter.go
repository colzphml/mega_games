package formatter

import (
	"fmt"
	"time"

	"github.com/colzphml/mega_games/discord_kafka_week_formatter/internal/store"
	"github.com/colzphml/mega_games/internal/common/weekmessage"
)

const postseasonNote = "Игра плейофф, расписание см. в игре"

// BuildWeekMessage renders the Telegram-ready text for a week-change post.
// deadline is how long players have to announce their match after the post
// goes out; it is added to the current time to produce the footer date, and
// comes from the caller's configuration (WEEK_ANNOUNCE_DEADLINE).
func BuildWeekMessage(payload store.WeekPayload, teams map[string]store.Team, games []store.Game, deadline time.Duration) (string, error) {
	if payload.Season == "" {
		return "", fmt.Errorf("invalid week payload")
	}

	title := ""
	if payload.Week > 0 {
		title = fmt.Sprintf("MEGA has advanced to %s Week %d", seasonTitle(payload.Season), payload.Week)
	} else if payload.Title != "" {
		title = payload.Title
	} else {
		return "", fmt.Errorf("invalid week payload")
	}

	deadlineAt := time.Now().In(time.Local).Add(deadline)
	if payload.Season == "postseason" {
		return weekmessage.Render(title, postseasonNote, nil, nil, deadlineAt)
	}
	renderTeams := make(map[string]weekmessage.Team, len(teams))
	for name, team := range teams {
		renderTeams[name] = weekmessage.Team{ShortName: team.ShortName, Player: team.Player}
	}
	renderGames := make([]weekmessage.Game, 0, len(games))
	for _, game := range games {
		renderGames = append(renderGames, weekmessage.Game{Away: game.Away, Home: game.Home})
	}
	return weekmessage.Render(title, "", renderTeams, renderGames, deadlineAt)
}

func seasonTitle(season string) string {
	if season == "preseason" {
		return "Pre Season"
	}
	if season == "postseason" {
		return "Post Season"
	}
	return "Regular Season"
}
