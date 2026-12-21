package client

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
)

const largeID int64 = 9007199254740993

func TestAuthHTTP(t *testing.T) {
	for _, tc := range []struct {
		name, body, field string
	}{
		{"large ID", `{"data":{"user_id":9007199254740993,"access_token":"new","session_id":"s"}}`, ""},
		{"missing field", `{"data":{"user_id":1,"access_token":"new"}}`, "auth.data.session_id"},
		{"wrong type", `{"data":{"user_id":"1","access_token":"new","session_id":"s"}}`, "auth.data.user_id"},
		{"missing envelope", `{}`, "data"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(tc.body)) }))
			defer s.Close()
			c := New(s.URL)
			c.Token = "old"
			err := c.Login("user", "cli")
			if tc.field != "" {
				if err == nil || !strings.Contains(err.Error(), tc.field) || c.Token != "old" || c.UserID != 0 {
					t.Fatalf("field %s, partial update %t, error %v", tc.field, c.Token != "old", err)
				}
				return
			}
			if err != nil || c.UserID != largeID || c.Token != "new" || c.SessionID != "s" {
				t.Fatalf("user_id=%d err=%v", c.UserID, err)
			}
		})
	}
}

func TestResponseID(t *testing.T) {
	got, err := ResponseID(json.RawMessage(`{"id":9007199254740993}`), nil)
	if err != nil || got != largeID {
		t.Fatalf("id=%d err=%v", got, err)
	}
	for _, v := range []string{`{}`, `{"id":null}`, `{"id":1.5}`, `{"id":9223372036854775808}`} {
		if _, err := ResponseID(json.RawMessage(v), nil); err == nil || !strings.Contains(err.Error(), "data.id") {
			t.Fatalf("%s: %v", v, err)
		}
	}
}

func TestWebSocketEventCursor(t *testing.T) {
	for _, tc := range []struct{ frame, field string }{
		{`{"type":"event","event_id":9007199254740993,"event":{"kind":"message.created"}}`, ""},
		{`{"type":"event","event":{"kind":"message.created"}}`, "event_id"},
		{`{"type":"event","event_id":"1","event":{"kind":"message.created"}}`, "event_id"},
		{`{"type":"event","event_id":0,"event":{}}`, "event.kind"},
		{`{"type":"error","error":{"code":"unauthorized"}}`, "unauthorized"},
	} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var u websocket.Upgrader
			conn, err := u.Upgrade(w, r, nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.Close()
			if err := conn.WriteMessage(websocket.TextMessage, []byte(tc.frame)); err != nil {
				t.Error(err)
			}
		}))
		func() {
			defer s.Close()
			conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(s.URL, "http"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			f, err := Read(conn, EventKind("message.created"))
			if tc.field != "" {
				if err == nil || !strings.Contains(err.Error(), tc.field) {
					t.Fatalf("%s: %v", tc.frame, err)
				}
			} else if err != nil || *f.EventID != largeID {
				t.Fatalf("frame=%v err=%v", f, err)
			}
		}()
	}
}

func TestMessageACK(t *testing.T) {
	const raw = `{"status":"server_received","message_id":9007199254740993,"seq":9007199254740993,"conversation_id":9007199254740993}`
	ack, err := MessageACK(json.RawMessage(raw))
	if err != nil || ack.MessageID != largeID || ack.Seq != largeID || ack.ConversationID != largeID {
		t.Fatalf("ack=%v err=%v", ack, err)
	}
	_, err = MessageACK(json.RawMessage(strings.Replace(raw, `"seq":9007199254740993`, `"seq":true`, 1)))
	var typeErr *json.UnmarshalTypeError
	if !errors.As(err, &typeErr) || !strings.Contains(err.Error(), "data.seq") {
		t.Fatalf("seq: %v", err)
	}
}
