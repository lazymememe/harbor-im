package im

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestPushBatchIntegration(t *testing.T) {
	if os.Getenv("HARBOR_PUSH_TEST") != "1" {
		t.Skip("set HARBOR_PUSH_TEST=1 with harbor_push_test")
	}
	s := pushTestService(t)
	ctx := context.Background()
	pushExec(t, s.DB, "DELETE FROM local_notifications")
	pushExec(t, s.DB, "DELETE FROM push_jobs")
	a, b := user(t, s), user(t, s)
	cid := direct(t, s, a, b)
	call(t, s, b, "device.push", UpdatePushTokenCommand{PushToken: "local"})
	for i := 0; i < 17; i++ {
		send(t, s, a, cid, fmt.Sprintf("batch %d", i))
	}
	reset := func() {
		pushExec(t, s.DB, "UPDATE push_jobs SET status='pending',attempts=0,lease_token='',lease_until=NULL,available_at=UTC_TIMESTAMP(6),last_error='' WHERE session_id=?", b.sid)
	}
	count := func(query string, args ...any) int {
		t.Helper()
		var n int
		if err := s.DB.QueryRow(query, args...).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	t.Run("SkipLocked", func(t *testing.T) {
		tx, err := s.DB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		var locked int64
		if err = tx.QueryRow("SELECT id FROM push_jobs WHERE session_id=? ORDER BY id LIMIT 1 FOR UPDATE", b.sid).Scan(&locked); err != nil {
			t.Fatal(err)
		}
		c, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		batch, err := s.claimPushBatch(c, 8)
		if err != nil || len(batch.leases) != 8 {
			t.Fatal(batch, err)
		}
		for _, l := range batch.leases {
			if l.ID == locked {
				t.Fatal("claimed locked task")
			}
		}
	})
	reset()
	t.Run("ConcurrentClaimsAndStaleCompletion", func(t *testing.T) {
		var wg sync.WaitGroup
		batches := make(chan pushBatch, 3)
		errs := make(chan error, 3)
		for i := 0; i < 3; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				batch, e := s.claimPushBatch(ctx, 8)
				batches <- batch
				errs <- e
			}()
		}
		wg.Wait()
		close(batches)
		close(errs)
		for e := range errs {
			if e != nil {
				t.Fatal(e)
			}
		}
		seen := map[int64]bool{}
		var old []pushBatch
		for batch := range batches {
			old = append(old, batch)
			for _, l := range batch.leases {
				if seen[l.ID] {
					t.Fatal("duplicate lease")
				}
				seen[l.ID] = true
			}
		}
		if len(seen) != 17 {
			t.Fatal("incomplete claim", len(seen))
		}
		pushExec(t, s.DB, "UPDATE push_jobs SET lease_until=UTC_TIMESTAMP(6)-INTERVAL 1 SECOND WHERE session_id=?", b.sid)
		var current []pushBatch
		for i := 0; i < 3; i++ {
			batch, e := s.claimPushBatch(ctx, 8)
			if e != nil {
				t.Fatal(e)
			}
			current = append(current, batch)
		}
		finish := func(batch pushBatch) {
			results := make([]pushResult, len(batch.leases))
			for i := range results {
				results[i].state = "done"
			}
			if e := s.finishPushBatch(ctx, batch, results); e != nil {
				t.Fatal(e)
			}
		}
		for _, batch := range old {
			finish(batch)
		}
		if n := count("SELECT COUNT(*) FROM push_jobs WHERE session_id=? AND status='processing'", b.sid); n != 17 {
			t.Fatal("stale completion changed new leases", n)
		}
		// Cancellation must also survive a completion from the current batch.
		cancelled := current[0].leases[0].ID
		pushExec(t, s.DB, "UPDATE push_jobs SET status='cancelled',lease_token='' WHERE id=?", cancelled)
		for _, batch := range current {
			finish(batch)
		}
		if count("SELECT COUNT(*) FROM push_jobs WHERE id=? AND status='cancelled'", cancelled) != 1 {
			t.Fatal("overwrote cancellation")
		}
	})
	reset()
	t.Run("MixedResultsAndRetryBudget", func(t *testing.T) {
		pushExec(t, s.DB, "UPDATE push_jobs SET attempts=7 WHERE session_id=? AND MOD(message_seq,2)=0", b.sid)
		// One message is no longer visible and must be cancelled without sending.
		pushExec(t, s.DB, "INSERT IGNORE INTO message_deletions(user_id,message_id) SELECT ?,id FROM messages WHERE conversation_id=? AND seq=1", b.uid, cid)
		for i := 0; i < 3; i++ {
			if _, e := s.WorkPush(ctx, pushFunc(func(_ context.Context, n Notification) error {
				if n.Seq%2 == 0 {
					return errors.New("transient")
				}
				return nil
			})); e != nil {
				t.Fatal(e)
			}
		}
		if n := count("SELECT COUNT(*) FROM push_jobs WHERE session_id=? AND status='failed' AND attempts=8", b.sid); n != 8 {
			t.Fatal("retry budget", n)
		}
		if n := count("SELECT COUNT(*) FROM push_jobs WHERE session_id=? AND status='done'", b.sid); n != 8 {
			t.Fatal("success grouping", n)
		}
		if n := count("SELECT COUNT(*) FROM push_jobs WHERE session_id=? AND status='cancelled'", b.sid); n != 1 {
			t.Fatal("visibility cancellation", n)
		}
		pushExec(t, s.DB, "DELETE FROM message_deletions WHERE user_id=?", b.uid)
	})
	reset()
	t.Run("OnlineDefersWithoutAttempt", func(t *testing.T) {
		if e := s.Redis.ZAdd(ctx, s.key("im:device:"+b.sid), redis.Z{Score: float64(time.Now().Add(time.Minute).Unix()), Member: "test"}).Err(); e != nil {
			t.Fatal(e)
		}
		defer s.Redis.Del(ctx, s.key("im:device:"+b.sid))
		if _, e := s.WorkPush(ctx, pushFunc(func(context.Context, Notification) error {
			t.Error("online device sent")
			return nil
		})); e != nil {
			t.Fatal(e)
		}
		if n := count("SELECT COUNT(*) FROM push_jobs WHERE session_id=? AND status='pending' AND attempts=0 AND available_at>UTC_TIMESTAMP(6)", b.sid); n != 8 {
			t.Fatal("deferral", n)
		}
	})
	reset()
	t.Run("ConfiguredCapacityAndCancellation", func(t *testing.T) {
		s.Config.PushConcurrency = 9
		defer func() { s.Config.PushConcurrency = 8 }()
		var active, peak atomic.Int64
		entered := make(chan struct{}, 17)
		p := pushFunc(func(c context.Context, _ Notification) error {
			n := active.Add(1)
			defer active.Add(-1)
			for old := peak.Load(); n > old; old = peak.Load() {
				if peak.CompareAndSwap(old, n) {
					break
				}
			}
			entered <- struct{}{}
			<-c.Done()
			return c.Err()
		})
		c, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.runPushQueue(c, p)
		}()
		defer func() {
			cancel()
			<-done
		}()
		for i := 0; i < 9; i++ {
			select {
			case <-entered:
			case <-time.After(3 * time.Second):
				t.Fatal("did not start all slots")
			}
		}
		if peak.Load() != 9 {
			t.Fatal("incorrect concurrency", peak.Load())
		}
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("shutdown stuck")
		}
		if active.Load() != 0 {
			t.Fatal("provider goroutines leaked")
		}
	})
	reset()
	t.Run("SlowSendDoesNotBlockFreeSlots", func(t *testing.T) {
		blocked := make(chan struct{})
		fast := make(chan struct{}, 17)
		c, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.runPushQueue(c, pushFunc(func(c context.Context, n Notification) error {
				if n.Seq == 1 {
					select {
					case <-blocked:
					case <-c.Done():
						return c.Err()
					}
				} else {
					fast <- struct{}{}
				}
				return nil
			}))
		}()
		defer func() {
			cancel()
			<-done
		}()
		for i := 0; i < 16; i++ {
			select {
			case <-fast:
			case <-time.After(3 * time.Second):
				t.Fatal("a slow send held up unrelated jobs")
			}
		}
		close(blocked)
		eventually(t, func() bool {
			return count("SELECT COUNT(*) FROM push_jobs WHERE session_id=? AND status='done'", b.sid) == 17
		})
	})

	reset()
	t.Run("ExhaustedCountsAsWork", func(t *testing.T) {
		pushExec(t, s.DB, "UPDATE push_jobs SET attempts=8 WHERE session_id=?", b.sid)
		for i := 0; i < 3; i++ {
			worked, e := s.WorkPush(ctx, nil)
			if !worked || e != nil {
				t.Fatal(worked, e)
			}
		}
		if worked, e := s.WorkPush(ctx, nil); worked || e != nil {
			t.Fatal(worked, e)
		}
		if n := count("SELECT COUNT(*) FROM push_jobs WHERE session_id=? AND status='failed'", b.sid); n != 17 {
			t.Fatal(n)
		}
	})
}
