package im

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"time"
)

var ErrInvalidDevice = errors.New("invalid device")

type Notification struct {
	JobID               int64
	SessionID, Token    string
	ConversationID, Seq int64
}

// Providers must honor ctx and use JobID as their idempotency key. Never send
// private message content in notification payloads.
type PushProvider interface {
	Send(context.Context, Notification) error
}

type LocalProvider struct{ DB *sql.DB }

func (p LocalProvider) Send(ctx context.Context, n Notification) error {
	if n.Token == "invalid" {
		return ErrInvalidDevice
	}
	if n.Token == "retry" {
		return errors.New("local injected transient failure")
	}
	_, e := p.DB.ExecContext(ctx, "INSERT IGNORE INTO local_notifications(job_id,session_id,conversation_id,message_seq) VALUES(?,?,?,?)", n.JobID, n.SessionID, n.ConversationID, n.Seq)
	return e
}

func retryDelay(attempt int64) time.Duration {
	return time.Duration(min(int64(3600), int64(1)<<min(attempt, 12))) * time.Second
}

// Each loop owns its scheduling. Slow push delivery never stalls Outbox or cleanup.
func (s *Service) RunWorker(ctx context.Context, p PushProvider) error {
	if p == nil {
		return errors.New("push provider required")
	}
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		s.runQueue(ctx, "outbox", s.Config.OutboxConcurrency, s.WorkOutbox)
	}()
	go func() {
		defer wg.Done()
		s.runPushQueue(ctx, p)
	}()
	go func() {
		defer wg.Done()
		tick := time.NewTicker(time.Minute)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				if err := s.Cleanup(ctx); err != nil && ctx.Err() == nil {
					s.Log.Error("cleanup failed", "error_class", errorClass(err))
				}
			}
		}
	}()
	wg.Wait()
	return nil
}

// runQueue starts a fixed set of consumers. Pending work stays in MySQL;
// each consumer claims leases immediately before processing a task or batch.
func (s *Service) runQueue(ctx context.Context, name string, concurrency int, work func(context.Context) (bool, error)) {
	if concurrency <= 0 {
		concurrency = 1
	}
	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				taskCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
				worked, err := work(taskCtx)
				cancel()
				if err != nil && ctx.Err() == nil {
					s.Log.Error("worker iteration failed", "queue", name, "error_class", errorClass(err))
				}
				if !worked || err != nil {
					timer := time.NewTimer(100 * time.Millisecond)
					select {
					case <-ctx.Done():
					case <-timer.C:
					}
					timer.Stop()
				}
			}
		}()
	}
	wg.Wait()
}
