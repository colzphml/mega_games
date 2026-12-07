package weekmessage

import (
	"fmt"
	"strings"
	"time"

	"github.com/colzphml/mega_games/internal/common/tgmarkdown"
)

type Team struct {
	ShortName string
	Player    string
}

type Game struct {
	Away string
	Home string
}

const cpuMarker = `\(CPU\)`

// Render formats the title, match list and deadline as Telegram MarkdownV2.
func Render(title, note string, teams map[string]Team, games []Game, deadline time.Time) (string, error) {
	var textBuilder strings.Builder
	textBuilder.WriteString(fmt.Sprintf("*%s*\n", tgmarkdown.Escape(title)))
	if note != "" {
		textBuilder.WriteString("\n" + tgmarkdown.Escape(note) + "\n")
	}
	for _, game := range games {
		away, awayOK := teams[game.Away]
		home, homeOK := teams[game.Home]
		if !awayOK || !homeOK {
			return "", fmt.Errorf("missing team data for %s @ %s", game.Away, game.Home)
		}
		textBuilder.WriteString(formatGameLine(away, home))
	}

	deadlineText := deadline.Format("02 Jan 2006 15:04")
	footer := fmt.Sprintf("❗️Пожалуйста, договоритесь прямо сейчас о матче во избежание затяжек шага.\n\nДо %s просьба указать анонс матча реплаем к этому посту", deadlineText)
	return fmt.Sprintf("%s\n\n_%s_", textBuilder.String(), tgmarkdown.Escape(footer)), nil
}

func formatGameLine(away, home Team) string {
	awayName := tgmarkdown.Escape(away.ShortName)
	homeName := tgmarkdown.Escape(home.ShortName)
	awayCPU := isCPU(away.Player)
	homeCPU := isCPU(home.Player)
	switch {
	case awayCPU && homeCPU:
		return fmt.Sprintf("\n%s%s @ %s%s", awayName, cpuMarker, homeName, cpuMarker)
	case awayCPU:
		return fmt.Sprintf("\n%s%s @ [%s](%s)", awayName, cpuMarker, homeName, tgmarkdown.EscapeLinkURL(telegramLink(home.Player)))
	case homeCPU:
		return fmt.Sprintf("\n[%s](%s) @ %s%s", awayName, tgmarkdown.EscapeLinkURL(telegramLink(away.Player)), homeName, cpuMarker)
	default:
		return fmt.Sprintf("\n[%s](%s) @ [%s](%s)", awayName, tgmarkdown.EscapeLinkURL(telegramLink(away.Player)), homeName, tgmarkdown.EscapeLinkURL(telegramLink(home.Player)))
	}
}

func telegramLink(player string) string {
	player = strings.TrimSpace(player)
	player = strings.TrimPrefix(player, "@")
	if player == "" || strings.EqualFold(player, "CPU") {
		return ""
	}
	return "t.me/" + player
}

func isCPU(player string) bool {
	player = strings.TrimSpace(player)
	return player == "" || strings.EqualFold(player, "CPU")
}
