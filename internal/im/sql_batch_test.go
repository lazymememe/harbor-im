package im

import (
	"context"
	"database/sql"
	"errors"
	"testing"
)

// Runs within the opt-in, isolated MySQL integration suite.
func testSQLBatchEvents(t *testing.T, s *Service) {
	t.Helper()
	a, b, c := user(t, s), user(t, s), user(t, s)
	ids := []int64{a.uid, b.uid, c.uid}
	ctx := context.Background()
	before := map[int64]M{}
	_, err := s.transact(ctx, sql.LevelReadCommitted, func(tx *Tx) any {
		for _, uid := range ids {
			before[uid] = tx.one("SELECT event_seq,conversation_revision FROM users WHERE id=?", uid)
		}
		questions := number(tx.one("SHOW SESSION STATUS LIKE 'Questions'")["Value"])
		tx.emit([]int64{c.uid, a.uid, b.uid, a.uid}, "message.created", M{"conversation_id": 123, "seq": 1})
		used := number(tx.one("SHOW SESSION STATUS LIKE 'Questions'")["Value"]) - questions - 1
		want := int64(3)
		if tx.directOutbox {
			want++
		}
		if used != want {
			t.Errorf("event fanout used %d SQL statements, want %d", used, want)
		}
		tx.emit(nil, "message.created", M{})
		for _, uid := range ids {
			row := tx.one("SELECT event_seq,conversation_revision FROM users WHERE id=?", uid)
			seq := number(before[uid]["event_seq"]) + 1
			if number(row["event_seq"]) != seq || number(row["conversation_revision"]) != number(before[uid]["conversation_revision"])+1 {
				t.Errorf("wrong watermark for %d: %v", uid, row)
			}
			if tx.count("SELECT COUNT(*) FROM events WHERE user_id=? AND seq=? AND kind='message.created'", uid, seq) != 1 || tx.count("SELECT COUNT(*) FROM outbox WHERE user_id=? AND event_seq=?", uid, seq) != 1 {
				t.Errorf("missing event/outbox for %d", uid)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	aborted := errors.New("rollback batched fanout")
	_, err = s.transact(ctx, sql.LevelReadCommitted, func(tx *Tx) any {
		tx.emit(ids, "receipt.changed", M{})
		must(aborted)
		return nil
	})
	if !errors.Is(err, aborted) {
		t.Fatal(err)
	}
	_, err = s.transact(ctx, sql.LevelRepeatableRead, func(tx *Tx) any {
		for _, uid := range ids {
			if tx.count("SELECT event_seq FROM users WHERE id=?", uid) != number(before[uid]["event_seq"])+1 {
				t.Errorf("aborted fanout leaked watermark for %d", uid)
			}
			if tx.count("SELECT COUNT(*) FROM events WHERE user_id=? AND seq>?", uid, number(before[uid]["event_seq"])+1) != 0 {
				t.Errorf("aborted fanout leaked events for %d", uid)
			}
			if tx.count("SELECT COUNT(*) FROM outbox WHERE user_id=? AND event_seq>?", uid, number(before[uid]["event_seq"])+1) != 0 {
				t.Errorf("aborted fanout leaked outbox for %d", uid)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
