package im

import (
	"context"
	"database/sql/driver"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

// The public sync command must still authenticate and validate its cursor on
// every empty poll, without a multi-statement transaction for an empty result.
func TestIdleSyncUsesOneAuthorizedSnapshotQuery(t *testing.T) {
	db := &outboxTestDB{}
	db.queryRows = func(query string) ([]string, [][]driver.Value) {
		switch {
		case strings.Contains(query, "JOIN users"):
			return []string{"event_seq", "event_floor"}, [][]driver.Value{{int64(7), int64(2)}}
		case strings.Contains(query, "FROM sessions"):
			return []string{"id", "user_id", "access_expires"}, [][]driver.Value{{"session", int64(4), time.Now().Add(time.Hour)}}
		case strings.Contains(query, "FROM users"):
			return []string{"event_seq", "event_floor"}, [][]driver.Value{{int64(7), int64(2)}}
		default:
			return []string{"seq", "kind", "data", "created_at"}, nil
		}
	}
	s := outboxTestService(t, db, func(context.Context, []kafka.Message) error { return nil })
	v, err := s.SyncEvents(context.Background(), strings.Repeat("a", 64), SyncEventsCommand{After: 7})
	if err != nil {
		t.Fatal(err)
	}
	result := v.(M)
	if len(result["events"].([]M)) != 0 || number(result["next_cursor"]) != 7 || number(result["high_watermark"]) != 7 || flag(result["has_more"]) {
		t.Fatal("empty synchronization semantics changed", result)
	}
	if len(db.queries) != 1 || db.beginCount != 0 {
		t.Fatalf("empty poll used %d SELECTs and %d transactions; require one authorized snapshot query", len(db.queries), db.beginCount)
	}
}

func TestIdleSyncPreservesAuthenticationCursorAndPendingEvents(t *testing.T) {
	for _, scenario := range []string{"invalid_token", "unknown_session", "before_floor", "future_cursor", "pending_events", "revoked_between_reads", "expired_between_reads"} {
		t.Run(scenario, func(t *testing.T) {
			db := &outboxTestDB{}
			db.queryRows = func(query string) ([]string, [][]driver.Value) {
				switch {
				case strings.Contains(query, "LEFT JOIN events"):
					cols := []string{"event_seq", "event_floor", "seq", "kind", "data", "created_at"}
					switch scenario {
					case "revoked_between_reads":
						return cols, nil
					case "expired_between_reads":
						return cols, [][]driver.Value{{int64(7), int64(7), nil, nil, nil, nil}}
					}
					return cols, [][]driver.Value{{int64(7), int64(2), int64(7), "message.created", `{"conversation_id":12,"seq":1}`, time.Now()}}
				case strings.Contains(query, "JOIN users"):
					if scenario == "unknown_session" {
						return []string{"event_seq", "event_floor"}, nil
					}
					return []string{"event_seq", "event_floor"}, [][]driver.Value{{int64(7), int64(2)}}
				case strings.Contains(query, "FROM sessions"):
					return []string{"id", "user_id", "access_expires"}, [][]driver.Value{{"session", int64(4), time.Now().Add(time.Hour)}}
				case strings.Contains(query, "FROM users"):
					return []string{"event_seq", "event_floor"}, [][]driver.Value{{int64(7), int64(2)}}
				default:
					return []string{"seq", "kind", "data", "created_at"}, [][]driver.Value{{int64(7), "message.created", `{"conversation_id":12,"seq":1}`, time.Now()}}
				}
			}
			s := outboxTestService(t, db, func(context.Context, []kafka.Message) error { return nil })
			access, after := strings.Repeat("a", 64), int64(7)
			want := 410
			switch scenario {
			case "invalid_token":
				access, want = "short", 401
			case "unknown_session":
				want = 401
			case "before_floor":
				after = 1
			case "future_cursor":
				after = 8
			case "revoked_between_reads":
				after, want = 6, 401
			case "pending_events", "expired_between_reads":
				after = 6
			}
			result, err := s.SyncEvents(context.Background(), access, SyncEventsCommand{After: after})
			if scenario == "pending_events" {
				if err != nil {
					t.Fatal(err)
				}
				data := result.(M)
				if len(data["events"].([]M)) != 1 || number(data["next_cursor"]) != 7 || db.beginCount != 0 || len(db.queries) != 2 {
					t.Fatal("pending events page or query count changed", data)
				}
				return
			}
			f, ok := err.(*Fault)
			if !ok || f.Status != want || db.beginCount != 0 {
				t.Fatal("authentication/cursor behavior changed", err)
			}
		})
	}
}

func TestHintedSyncReadsAnAuthorizedPage(t *testing.T) {
	for _, tc := range []struct {
		name   string
		rows   [][]driver.Value
		after  int64
		status int
	}{
		{"stale_hint", [][]driver.Value{{int64(8), int64(2), nil, nil, nil, nil}}, 8, 0},
		{"revoked", nil, 7, 401},
		{"expired_cursor", [][]driver.Value{{int64(8), int64(8), nil, nil, nil, nil}}, 7, 410},
		{"future_cursor", [][]driver.Value{{int64(8), int64(2), nil, nil, nil, nil}}, 9, 410},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &outboxTestDB{columns: []string{"event_seq", "event_floor", "seq", "kind", "data", "created_at"}, rows: tc.rows}
			service := outboxTestService(t, db, func(context.Context, []kafka.Message) error { return nil })
			result, err := service.SyncEvents(context.Background(), strings.Repeat("a", 64), SyncEventsCommand{After: tc.after, preferPage: true})
			if len(db.queries) != 1 || !strings.Contains(db.queries[0].query, "LEFT JOIN events") {
				t.Fatalf("hint should use one authorized page query: %v", db.queries)
			}
			if tc.status == 0 {
				if err != nil {
					t.Fatal(err)
				}
				page := result.(M)
				if len(page["events"].([]M)) != 0 || number(page["next_cursor"]) != tc.after {
					t.Fatal(page)
				}
			} else if fault, ok := err.(*Fault); !ok || fault.Status != tc.status {
				t.Fatalf("got %v, want %d", err, tc.status)
			}
		})
	}
}
