package im

import (
	"context"
	"database/sql/driver"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

func TestMessageGetUsesOneAuthorizedSnapshotQuery(t *testing.T) {
	columns := []string{
		"id",
		"conversation_id",
		"seq",
		"sender_id",
		"client_msg_id",
		"kind",
		"text",
		"file_id",
		"reply_seq",
		"mentions",
		"mention_all",
		"recalled",
		"created_at",
		"fingerprint",
	}
	values := []driver.Value{
		int64(5),
		int64(12),
		int64(3),
		int64(4),
		"client-1",
		"text",
		"hello",
		"",
		int64(0),
		"[]",
		int64(0),
		int64(0),
		time.Now(),
		"private fingerprint",
	}
	db := &outboxTestDB{}
	db.queryRows = func(query string) ([]string, [][]driver.Value) {
		switch {
		case strings.Contains(query, "AS read_state"):
			return append([]string{"read_state"}, columns...), [][]driver.Value{append([]driver.Value{int64(0)}, values...)}
		case strings.Contains(query, "FROM sessions"):
			return []string{"id", "user_id", "access_expires"}, [][]driver.Value{{"session", int64(4), time.Now().Add(time.Hour)}}
		case strings.Contains(query, "FROM conversations"):
			return []string{"id", "kind", "owner_id", "seq", "muted", "dissolved"}, [][]driver.Value{{int64(12), "direct", int64(4), int64(3), int64(0), int64(0)}}
		case strings.Contains(query, "FROM members"):
			return []string{"user_id", "role", "joined_seq", "clear_seq", "read_seq", "delivered_seq", "muted_until"}, [][]driver.Value{{int64(4), "member", int64(0), int64(0), int64(0), int64(0), nil}}
		case strings.Contains(query, "FROM message_deletions"):
			return []string{"COUNT(*)"}, [][]driver.Value{{int64(0)}}
		default:
			return columns, [][]driver.Value{values}
		}
	}
	s := outboxTestService(t, db, func(context.Context, []kafka.Message) error { return nil })
	v, err := s.GetMessage(context.Background(), strings.Repeat("a", 64), GetMessageCommand{ConversationID: 12, Seq: 3})
	if err != nil {
		t.Fatal(err)
	}
	message := v.(M)
	if str(message["text"]) != "hello" || number(message["id"]) != 5 || number(message["conversation_id"]) != 12 {
		t.Fatal("message content changed", message)
	}
	if _, ok := message["fingerprint"]; ok {
		t.Fatal("fingerprint exposed")
	}
	if _, ok := message["read_state"]; ok {
		t.Fatal("authorization marker exposed")
	}
	if len(db.queries) != 1 || db.beginCount != 0 {
		t.Fatalf("message read used %d SELECTs and %d transactions; require one authorized snapshot query", len(db.queries), db.beginCount)
	}
}
