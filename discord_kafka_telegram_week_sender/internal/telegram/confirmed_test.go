package telegram

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestConfirmedSendClassifiesOnlyExplicitTelegramRefusals(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    int
		body      string
		messageID int64
		rejected  bool
	}{
		{name: "success", status: 200, body: `{"ok":true,"result":{"message_id":814}}`, messageID: 814},
		{name: "rate limited", status: 429, body: `{"ok":false,"error_code":429,"description":"Too Many Requests"}`, rejected: true},
		{name: "unknown on server error", status: 502, body: `{"ok":false,"error_code":502,"description":"Bad Gateway"}`},
		{name: "unknown on generic response", status: 429, body: `{}`},
		{name: "unknown on incomplete success", status: 200, body: `{"ok":true,"result":{}}`},
		{name: "unknown on invalid body", status: 400, body: "bad gateway"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/getMe") {
					_, _ = w.Write([]byte(`{"ok":true,"result":{"id":1}}`))
					return
				}
				_ = r.ParseForm()
				if r.PostForm.Get("parse_mode") != "MarkdownV2" || r.PostForm.Get("disable_web_page_preview") != "true" || r.PostForm.Get("chat_id") != "1" || r.PostForm.Get("text") != "*test*" {
					t.Errorf("sendMessage form = %v", r.PostForm)
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			id, err := newTestClient(t, srv).SendConfirmedWeekMessage(t.Context(), "*test*")
			if id != tc.messageID || (err == nil) != (tc.messageID > 0) || errors.Is(err, ErrRejected) != tc.rejected {
				t.Fatalf("send result = (%d, %v), want id=%d rejected=%v", id, err, tc.messageID, tc.rejected)
			}
		})
	}
}
