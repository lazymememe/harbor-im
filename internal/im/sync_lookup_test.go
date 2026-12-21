package im

import (
	"context"
	"crypto/sha256"
	"database/sql/driver"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/segmentio/kafka-go"
)

func TestConcurrentSyncLookupsKeepEachSessionAndCursor(t *testing.T) {
	tokens := []string{strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64), strings.Repeat("d", 64)}
	high := []int64{8, 11, 6, 0}
	floor := []int64{2, 4, 1, 0}
	db := &outboxTestDB{}
	db.queryRows = func(string) ([]string, [][]driver.Value) {
		rows := make([][]driver.Value, 0, 3)
		for i := 0; i < 3; i++ {
			hash := sha256.Sum256([]byte(tokens[i]))
			rows = append(rows, []driver.Value{hash[:], high[i], floor[i]})
		}
		return []string{"access_hash", "event_seq", "event_floor"}, rows
	}
	s := outboxTestService(t, db, func(context.Context, []kafka.Message) error { return nil })
	s.syncLookups = newSyncLookupPool(s.DB, s.Metrics)
	t.Cleanup(s.syncLookups.close)
	const callers = 64
	start := make(chan struct{})
	var ready, done sync.WaitGroup
	ready.Add(callers)
	done.Add(callers)
	for i := 0; i < callers; i++ {
		go func(i int) {
			defer done.Done()
			ready.Done()
			<-start
			user := i % 4
			out, err := s.SyncEvents(context.Background(), tokens[user], SyncEventsCommand{After: high[user]})
			if user == 3 {
				var f *Fault
				if !errors.As(err, &f) || f.Status != 401 {
					t.Errorf("missing session was authenticated: %v", err)
				}
				return
			}
			if err != nil {
				t.Error(err)
				return
			}
			data := out.(M)
			if len(data["events"].([]M)) != 0 || number(data["next_cursor"]) != high[user] {
				t.Errorf("another session's cursor returned: %v", data)
			}
		}(i)
	}
	ready.Wait()
	close(start)
	done.Wait()
	if len(db.queries) >= callers {
		t.Fatal("concurrent lookups were not coalesced", len(db.queries))
	}
	if outboxCounter(t, s.Metrics.SyncLookupTasks) != callers {
		t.Fatal("batched requests lost")
	}
}

func TestSyncLookupDoesNotCacheIdentityAndIsolatesCancellation(t *testing.T) {
	access := strings.Repeat("a", 64)
	hash := sha256.Sum256([]byte(access))
	high := int64(7)
	revoked := false
	db := &outboxTestDB{}
	db.queryRows = func(string) ([]string, [][]driver.Value) {
		var rows [][]driver.Value
		if !revoked {
			rows = [][]driver.Value{{hash[:], high, int64(2)}}
		}
		return []string{"access_hash", "event_seq", "event_floor"}, rows
	}
	s := outboxTestService(t, db, func(context.Context, []kafka.Message) error { return nil })
	s.syncLookups = newSyncLookupPool(s.DB, s.Metrics)
	t.Cleanup(s.syncLookups.close)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.SyncEvents(ctx, access, SyncEventsCommand{After: 7}); !errors.Is(err, context.Canceled) {
		t.Fatal("cancelled lookup did not stop", err)
	}
	if _, err := s.SyncEvents(context.Background(), access, SyncEventsCommand{After: 7}); err != nil {
		t.Fatal("one cancellation poisoned other callers", err)
	}
	db.mu.Lock()
	high = 8
	db.mu.Unlock()
	if _, err := s.SyncEvents(context.Background(), access, SyncEventsCommand{After: 8}); err != nil {
		t.Fatal("watermark was cached", err)
	}
	db.mu.Lock()
	revoked = true
	db.mu.Unlock()
	_, err := s.SyncEvents(context.Background(), access, SyncEventsCommand{After: 8})
	var f *Fault
	if !errors.As(err, &f) || f.Status != 401 {
		t.Fatal("revoked session result was cached", err)
	}
}
