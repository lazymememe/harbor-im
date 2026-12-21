package main

import (
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestFetchedMessage(t *testing.T) {
	const payload = `{"data":{"id":9007199254740993,"sender_id":9007199254740993,"client_msg_id":"key","conversation_id":9007199254740993,"seq":9007199254740993,"text":"bench:key"}}`
	const id = 9007199254740993
	for _, tc := range []struct{ name, body, field string }{
		{"large identities", payload, ""},
		{"missing sequence", strings.Replace(payload, `"seq":9007199254740993,`, "", 1), "data.seq"},
		{"invalid sender", strings.Replace(payload, `"sender_id":9007199254740993`, `"sender_id":"1"`, 1), "data.sender_id"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg, err := decodeFetchedMessage(&http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(tc.body))})
			if tc.field != "" {
				if err == nil || !strings.Contains(err.Error(), tc.field) {
					t.Fatalf("expected %s, got %v", tc.field, err)
				}
				return
			}
			if err != nil || msg.ID != id || msg.Seq != id || msg.ConversationID != id || msg.SenderID != id {
				t.Fatalf("msg=%+v err=%v", msg, err)
			}
		})
	}
}
