package im

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestCleanupBatchesIntegration(t *testing.T) {
	dsn := os.Getenv("HARBOR_CLEANUP_TEST_DSN")
	if dsn == "" {
		t.Skip("set HARBOR_CLEANUP_TEST_DSN to a fresh harbor_cleanup_test database")
	}
	ctx := context.Background()
	s, err := OpenCleanup(Config{DSN: dsn, S3Key: "test", S3Secret: "test", EventRetention: 24 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var database string
	var tables int
	err = s.DB.QueryRowContext(ctx, "SELECT DATABASE(), (SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE())").Scan(&database, &tables)
	if err != nil || database != "harbor_cleanup_test" || tables != 0 {
		t.Fatalf("expected a fresh harbor_cleanup_test database, got %q with %d tables: %v", database, tables, err)
	}
	if err := MigrateDatabase(ctx, dsn); err != nil {
		t.Fatal(err)
	}

	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := s.DB.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	const uid = 1
	const high = cleanupBatchSize + 3
	exec("INSERT INTO users(id,username,password_hash,display_name,event_seq) VALUES(1,'cleanup','test','Cleanup',?)", high)
	cutoff := time.Now().UTC().Add(-s.Config.EventRetention)
	old, fresh := cutoff.Add(-time.Hour), cutoff.Add(time.Hour)
	for seq := 1; seq <= high; seq++ {
		created := old
		if seq == high-1 {
			created = fresh
		}
		exec("INSERT INTO events(user_id,seq,kind,data,created_at) VALUES(?,?,'test','{}',?)", uid, seq, created)
	}
	exec("INSERT INTO outbox(user_id,event_seq,status) VALUES(1,1,'done'),(1,2,'pending'),(1,?,'done')", high)

	check := func(floor, events, done int) {
		t.Helper()
		var gotFloor, gotEvents, gotDone, pending int
		err := s.DB.QueryRowContext(ctx, `SELECT event_floor,
			(SELECT COUNT(*) FROM events WHERE user_id=1),
			(SELECT COUNT(*) FROM outbox WHERE user_id=1 AND status='done'),
			(SELECT COUNT(*) FROM outbox WHERE user_id=1 AND status='pending')
			FROM users WHERE id=1`).Scan(&gotFloor, &gotEvents, &gotDone, &pending)
		if err != nil || gotFloor != floor || gotEvents != events || gotDone != done || pending != 1 {
			t.Fatalf("floor=%d events=%d done=%d pending=%d err=%v", gotFloor, gotEvents, gotDone, pending, err)
		}
	}
	for _, verify := range []struct{ floor, events, done int }{
		{cleanupBatchSize, 3, 1},
		{cleanupBatchSize + 1, 2, 1},
		{cleanupBatchSize + 1, 2, 1},
	} {
		if err := s.Cleanup(ctx); err != nil {
			t.Fatal(err)
		}
		check(verify.floor, verify.events, verify.done)
	}
	exec("UPDATE events SET created_at=? WHERE user_id=1 AND seq=?", old, high-1)
	if err := s.Cleanup(ctx); err != nil {
		t.Fatal(err)
	}
	check(high, 0, 0)
}
