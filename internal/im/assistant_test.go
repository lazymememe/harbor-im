package im

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestAssistantForwarding(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/suggestions" || r.Method != "POST" || r.Header.Get("Authorization") != "Bearer private-user-token" {
			t.Error("incorrect assistant request")
		}
		var in suggestionInput
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.ConversationID != 12 || in.Draft != "润色草稿" {
			t.Error("input was not preserved", err)
		}
		writeJSON(w, 200, M{"data": M{"mode": "polish", "candidates": []M{{"text": "一"}, {"text": "二"}, {"text": "三"}}}})
	}))
	defer backend.Close()
	g := &Gateway{Config: Config{AssistantURL: backend.URL}}
	out, err := g.suggestions(context.Background(), "private-user-token", suggestionInput{12, "润色草稿"})
	if err != nil || !strings.Contains(string(out), "polish") {
		t.Fatal(string(out), err)
	}
}

func TestAssistantFailures(t *testing.T) {
	for _, tc := range []struct {
		name, body   string
		status, want int
	}{
		{"context_changed", `{"error":{"code":"context_changed","message":"请重新生成"}}`, 409, 409},
		{"content_blocked", `{"error":{"code":"assistant_content_blocked","message":"无法为此内容生成建议"}}`, 422, 422},
		{"not_configured", `{"error":{"code":"assistant_not_configured","message":"请配置模型"}}`, 503, 503},
		{"invalid_json", `not JSON`, 200, 502},
		{"missing_data", `{}`, 200, 502},
		{"null_data", `{"data":null}`, 200, 502},
		{"trailing_data", `{"data":{"mode":"reply"}} {}`, 200, 502},
		{"unexpected_error", `{"secret":"do not expose"}`, 500, 502},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer backend.Close()
			g := &Gateway{Config: Config{AssistantURL: backend.URL}}
			_, err := g.suggestions(context.Background(), "access", suggestionInput{12, ""})
			var fault *Fault
			if !errors.As(err, &fault) || fault.Status != tc.want || strings.Contains(fault.Message, "secret") {
				t.Fatal("incorrect error", err)
			}
		})
	}
	_, err := (&Gateway{}).suggestions(context.Background(), "access", suggestionInput{12, ""})
	var fault *Fault
	if !errors.As(err, &fault) || fault.Code != "assistant_not_configured" {
		t.Fatal(err)
	}
}

func TestAssistantDeadlineAndNoRedirect(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(100 * time.Millisecond):
		}
	}))
	defer backend.Close()
	g := &Gateway{Config: Config{AssistantURL: backend.URL}}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, err := g.suggestions(ctx, "access", suggestionInput{12, ""})
	var fault *Fault
	if !errors.As(err, &fault) || fault.Status != 504 {
		t.Fatal(err)
	}
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("followed redirect with user token") }))
	defer target.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer redirect.Close()
	g.Config.AssistantURL = redirect.URL
	if _, err = g.suggestions(context.Background(), "access", suggestionInput{12, ""}); err == nil {
		t.Fatal("redirect accepted")
	}
}
