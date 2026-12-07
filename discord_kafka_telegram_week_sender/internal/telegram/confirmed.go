package telegram

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	tgbotapi "github.com/go-telegram-bot-api/telegram-bot-api"
)

// ErrRejected identifies an explicit Telegram refusal before delivery.
var ErrRejected = errors.New("telegram rejected message")

// SendConfirmedWeekMessage returns the ID assigned by Telegram.
func (c *Client) SendConfirmedWeekMessage(ctx context.Context, text string) (int64, error) {
	form := url.Values{
		"chat_id":                  {strconv.FormatInt(c.chatID, 10)},
		"text":                     {text},
		"parse_mode":               {"MarkdownV2"},
		"disable_web_page_preview": {"true"},
	}
	endpoint := fmt.Sprintf(tgbotapi.APIEndpoint, c.bot.Token, "sendMessage")
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return 0, fmt.Errorf("build telegram request: %s", redactToken(err.Error(), c.bot.Token))
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	// Reject redirects to prevent a second POST in an ambiguous attempt.
	client := *c.bot.Client
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("send telegram message: %s", redactToken(err.Error(), c.bot.Token))
	}
	defer resp.Body.Close()

	var result struct {
		OK          *bool  `json:"ok"`
		ErrorCode   int    `json:"error_code"`
		Description string `json:"description"`
		Result      struct {
			MessageID int64 `json:"message_id"`
		} `json:"result"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return 0, fmt.Errorf("decode telegram response: %s", redactToken(err.Error(), c.bot.Token))
	}
	if result.OK != nil && *result.OK && resp.StatusCode == http.StatusOK && result.Result.MessageID > 0 {
		return result.Result.MessageID, nil
	}
	if result.OK != nil && !*result.OK && resp.StatusCode >= 400 && resp.StatusCode < 500 &&
		result.ErrorCode == resp.StatusCode && result.Description != "" && result.Result.MessageID == 0 {
		return 0, fmt.Errorf("%w (%d): %s", ErrRejected, result.ErrorCode, redactToken(result.Description, c.bot.Token))
	}
	return 0, fmt.Errorf("unexpected telegram response (HTTP %d)", resp.StatusCode)
}
