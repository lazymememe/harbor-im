package im

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
)

func TestPushBatchClaimAndGroupedCompletion(t *testing.T) {
	db := &outboxTestDB{columns: []string{"id", "attempts", "session_id", "conversation_id", "message_seq"}}
	for i := int64(1); i <= 8; i++ {
		db.rows = append(db.rows, []driver.Value{i, i - 1, "session", int64(10), i})
	}
	db.rows = append(db.rows, []driver.Value{int64(9), int64(8), "session", int64(10), int64(9)})
	s := outboxTestService(t, db, nil)
	b, err := s.claimPushBatch(context.Background(), 8)
	if err != nil || !b.found || len(b.leases) != 8 || !db.committed {
		t.Fatal(b, err)
	}
	if len(db.queries) != 1 || !strings.Contains(db.queries[0].query, "FOR UPDATE SKIP LOCKED") || db.queries[0].args[0].Value != int64(8) {
		t.Fatal("unbounded claim", db.queries)
	}
	if len(db.execs) != 2 || !strings.Contains(db.execs[0].query, "attempts_exhausted") {
		t.Fatal("exhausted row not retired")
	}
	for i, l := range b.leases {
		if l.Token != b.token || l.Token == "" || l.Attempts != int64(i+1) {
			t.Fatal("incorrect lease", l)
		}
	}
	results := []pushResult{
		{state: "done"},
		{state: "done"},
		{state: "cancelled"},
		{state: "deferred"},
		{state: "retry"},
		{state: "retry"},
		{state: "done"},
		{state: "retry"},
	}
	if err = s.finishPushBatch(context.Background(), b, results); err != nil {
		t.Fatal(err)
	}
	if len(db.execs) != 6 {
		t.Fatalf("expected 4 grouped completions, got %d", len(db.execs)-2)
	}
	for _, call := range db.execs[2:] {
		if !strings.Contains(call.query, "WHERE status='processing' AND (id,lease_token) IN (") {
			t.Fatal("completion not fenced", call)
		}
	}
	if !strings.Contains(db.execs[4].query, "attempts=GREATEST(attempts-1,0)") || !strings.Contains(db.execs[5].query, "CASE WHEN attempts>=?") || !strings.Contains(db.execs[5].query, "POW(2,") {
		t.Fatal("defer/retry budget or delay lost")
	}
}

func TestPushBatchEmptyAndCommitFailure(t *testing.T) {
	for _, fail := range []bool{false, true} {
		db := &outboxTestDB{columns: []string{"id", "attempts", "session_id", "conversation_id", "message_seq"}}
		if fail {
			db.rows = [][]driver.Value{{int64(1), int64(0), "session", int64(2), int64(3)}}
			db.commitErr = errors.New("commit failed")
		}
		s := outboxTestService(t, db, nil)
		worked, err := s.WorkPush(context.Background(), nil)
		if worked || (fail && !errors.Is(err, db.commitErr)) || (!fail && err != nil) {
			t.Fatal(worked, err)
		}
	}
}

func TestPushBatchCompletionSurfacesEveryError(t *testing.T) {
	want := errors.New("completion failed")
	lookup := errors.New("target lookup failed")
	db := &outboxTestDB{finishErr: want}
	s := outboxTestService(t, db, nil)
	b := pushBatch{token: "generation", leases: []Lease{{ID: 1}, {ID: 2}, {ID: 3}}}
	err := s.finishPushBatch(context.Background(), b, []pushResult{{state: "done"}, {state: "retry"}, {err: lookup}})
	if !errors.Is(err, want) || !errors.Is(err, lookup) || len(db.execs) != 2 {
		t.Fatal("lost errors or skipped unrelated completions", err)
	}
}

func TestPushCompletionFencesDifferentClaimGenerations(t *testing.T) {
	db := &outboxTestDB{}
	s := outboxTestService(t, db, nil)
	b := pushBatch{leases: []Lease{{ID: 10, Token: "first"}, {ID: 20, Token: "second"}}}
	if err := s.finishPushBatch(context.Background(), b, []pushResult{{state: "done"}, {state: "done"}}); err != nil {
		t.Fatal(err)
	}
	if len(db.execs) != 1 {
		t.Fatal("did not merge generations")
	}
	args := db.execs[0].args
	if len(args) != 4 || args[0].Value != int64(10) || args[1].Value != "first" || args[2].Value != int64(20) || args[3].Value != "second" {
		t.Fatal("lost per-row generation fence", args)
	}
}
