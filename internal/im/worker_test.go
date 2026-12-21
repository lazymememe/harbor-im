package im

import (
	"context"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"
)

func TestQueueWorkersBoundsAndCancellation(t *testing.T) {
	s := &Service{Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered := make(chan struct{}, 16)
	var active, peak atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.runQueue(ctx, "test", 4, func(c context.Context) (bool, error) {
			n := active.Add(1)
			defer active.Add(-1)
			for old := peak.Load(); n > old; old = peak.Load() {
				if peak.CompareAndSwap(old, n) {
					break
				}
			}
			entered <- struct{}{}
			<-c.Done()
			return true, c.Err()
		})
	}()
	// Verify actual parallelism, not just a configured capacity.
	for i := 0; i < 2; i++ {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("workers did not execute concurrently")
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("cancel did not stop running workers")
	}
	if peak.Load() > 4 || active.Load() != 0 {
		t.Fatalf("peak=%d active=%d", peak.Load(), active.Load())
	}
}

func TestWorkerConcurrencyConfig(t *testing.T) {
	for _, value := range []string{"0", "-1", "65", "invalid"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv("OUTBOX_CONCURRENCY", value)
			defer func() {
				if recover() == nil {
					t.Fatal("invalid capacity accepted")
				}
			}()
			LoadConfig()
		})
	}
	t.Setenv("OUTBOX_CONCURRENCY", "4")
	t.Setenv("PUSH_CONCURRENCY", "8")
	c := LoadConfig()
	if c.OutboxConcurrency != 4 || c.PushConcurrency != 8 {
		t.Fatal("incorrect queue capacities")
	}
}
