package im

import (
	"context"
	"database/sql/driver"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

func TestAuthenticateUsesOneLiveReadWithoutTransaction(t *testing.T) {
	expires := time.Now().Add(time.Hour)
	db := &outboxTestDB{columns: []string{"id", "user_id", "access_expires"}, rows: [][]driver.Value{{"current-session", int64(4), expires}}}
	s := outboxTestService(t, db, func(context.Context, []kafka.Message) error { return nil })
	actor, err := s.Authenticate(context.Background(), strings.Repeat("a", 64))
	if err != nil || actor.UserID != 4 || actor.SessionID != "current-session" || !actor.Expires.Equal(expires) {
		t.Fatal("identity changed", actor, err)
	}
	if len(db.queries) != 1 || db.beginCount != 0 {
		t.Fatalf("read authentication used %d SELECTs and %d transactions; require one live query", len(db.queries), db.beginCount)
	}
}
