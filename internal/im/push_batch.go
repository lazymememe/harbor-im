package im

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

const pushBatchSize = 8

type pushBatch struct {
	token  string
	leases []Lease
	found  bool
}

type pushResult struct {
	state string
	err   error
}

// 领取一批worker任务
func (s *Service) claimPushBatch(ctx context.Context, limit int) (pushBatch, error) {
	v, err := s.transact(ctx, sql.LevelReadCommitted, func(t *Tx) any {
		rows := t.rows("SELECT id,attempts,session_id,conversation_id,message_seq FROM push_jobs WHERE (status='pending' AND available_at<=UTC_TIMESTAMP(6)) OR (status='processing' AND lease_until<=UTC_TIMESTAMP(6)) ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED", limit)
		b := pushBatch{found: len(rows) != 0}
		var eligible, exhausted []int64
		for _, r := range rows {
			if number(r["attempts"]) >= PushQueue.maxAttempts() {
				exhausted = append(exhausted, number(r["id"]))
				continue
			}
			eligible = append(eligible, number(r["id"]))
			b.leases = append(b.leases, Lease{
				Kind:           PushQueue,
				ID:             number(r["id"]),
				Attempts:       number(r["attempts"]) + 1,
				SessionID:      str(r["session_id"]),
				ConversationID: number(r["conversation_id"]),
				MessageSeq:     number(r["message_seq"]),
			})
		}
		if len(exhausted) > 0 {
			where, args := outboxIDs(exhausted)
			t.exec("UPDATE push_jobs SET status='failed',lease_token='',lease_until=NULL,last_error='attempts_exhausted' WHERE id IN ("+where+")", args...)
		}
		if len(eligible) > 0 {
			b.token = id()
			where, ids := outboxIDs(eligible)
			args := append([]any{b.token, time.Now().UTC().Add(taskLease)}, ids...)
			t.exec("UPDATE push_jobs SET status='processing',attempts=attempts+1,lease_token=?,lease_until=? WHERE id IN ("+where+")", args...)
			for i := range b.leases {
				b.leases[i].Token = b.token
			}
		}
		return b
	})
	if err != nil {
		return pushBatch{}, err
	}
	return v.(pushBatch), nil
}

// sendPush does no ordinary completion writes. Invalid-device responses retain
// their session-before-job transaction and token-version checks.
func (s *Service) sendPush(ctx context.Context, l *Lease, p PushProvider) pushResult {
	target, err := s.pushTarget(ctx, l)
	if err != nil {
		return pushResult{err: err}
	}
	if target == nil {
		return pushResult{state: "cancelled"}
	}
	online, err := s.Redis.ZCount(ctx, s.key(fmt.Sprintf("im:device:%s", l.SessionID)), fmt.Sprint(time.Now().Unix()), "+inf").Result()
	if err == nil && online > 0 {
		return pushResult{state: "deferred"}
	}
	if err == nil {
		sendCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = p.Send(sendCtx, target.Notification)
		cancel()
	}
	if err == nil {
		return pushResult{state: "done"}
	}
	if errors.Is(err, ErrInvalidDevice) {
		return pushResult{err: s.disableInvalidTarget(ctx, l, target)}
	}
	s.Metrics.Failures.Inc()
	return pushResult{state: "retry"}
}

func (s *Service) finishPushBatch(ctx context.Context, b pushBatch, results []pushResult) error {
	var errs []error
	for _, state := range []string{"done", "cancelled", "deferred", "retry"} {
		var owned []any
		var placeholders []string
		for i, result := range results {
			if result.state == state {
				owned = append(owned, b.leases[i].ID, b.leases[i].Token)
				placeholders = append(placeholders, "(?,?)")
			}
		}
		if len(owned) == 0 {
			continue
		}
		set := "status='" + state + "',last_error=''"
		var args []any
		switch state {
		case "deferred":
			set = "status='pending',last_error='',attempts=GREATEST(attempts-1,0),available_at=?"
			args = append(args, time.Now().UTC().Add(30*time.Second))
		case "retry":
			set = "status=CASE WHEN attempts>=? THEN 'failed' ELSE 'pending' END,last_error='push_failed',available_at=TIMESTAMPADD(SECOND,LEAST(3600,POW(2,LEAST(attempts,12))),UTC_TIMESTAMP(6))"
			args = append(args, PushQueue.maxAttempts())
		}
		args = append(args, owned...)
		_, err := s.DB.ExecContext(ctx, "UPDATE push_jobs SET "+set+",lease_token='',lease_until=NULL WHERE status='processing' AND (id,lease_token) IN ("+strings.Join(placeholders, ",")+")", args...)
		errs = append(errs, err)
	}
	for _, result := range results {
		errs = append(errs, result.err)
	}
	return errors.Join(errs...)
}

// WorkPush claims a partial batch immediately and runs every leased task in
// parallel. It never leases more tasks than this call can start immediately.
func (s *Service) WorkPush(ctx context.Context, p PushProvider) (bool, error) {
	return s.workPushBatch(ctx, p, min(pushBatchSize, max(1, s.Config.PushConcurrency)))
}

func (s *Service) workPushBatch(ctx context.Context, p PushProvider, size int) (bool, error) {
	b, err := s.claimPushBatch(ctx, size)
	if err != nil || len(b.leases) == 0 {
		return b.found, err
	}
	results := make([]pushResult, len(b.leases))
	var wg sync.WaitGroup
	for i := range b.leases {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i] = s.sendPush(ctx, &b.leases[i], p)
		}()
	}
	wg.Wait()
	return true, s.finishPushBatch(ctx, b, results)
}

// runPushQueue leases only free slots. Finished tasks are flushed together,
// while slow sends retain their own slots and never hold up the next claim.
func (s *Service) runPushQueue(ctx context.Context, p PushProvider) {
	capacity := max(1, s.Config.PushConcurrency)
	type completedPush struct {
		lease  Lease
		result pushResult
	}
	ready := make(chan completedPush, capacity)
	active := 0
	nextPoll := time.Time{}
	var pending []completedPush
	logError := func(err error) {
		if err != nil && ctx.Err() == nil {
			s.Log.Error("worker iteration failed", "queue", "push", "error_class", errorClass(err))
		}
	}
	for ctx.Err() == nil {
		// Include every result already available without waiting for a full batch.
	drain:
		for {
			select {
			case done := <-ready:
				active--
				pending = append(pending, done)
			default:
				break drain
			}
		}

		claimed := false
		if active < capacity && !time.Now().Before(nextPoll) {
			c, cancel := context.WithTimeout(ctx, 10*time.Second)
			b, err := s.claimPushBatch(c, min(pushBatchSize, capacity-active))
			cancel()
			logError(err)
			if err == nil && b.found {
				for _, lease := range b.leases {
					active++
					go func() {
						c, cancel := context.WithTimeout(ctx, 10*time.Second)
						result := s.sendPush(c, &lease, p)
						cancel()
						ready <- completedPush{lease: lease, result: result}
					}()
				}
				claimed = true
			} else {
				nextPoll = time.Now().Add(100 * time.Millisecond)
			}
		}
		if len(pending) > 0 {
			b := pushBatch{}
			results := make([]pushResult, 0, len(pending))
			for _, done := range pending {
				b.leases = append(b.leases, done.lease)
				results = append(results, done.result)
			}
			c, cancel := context.WithTimeout(ctx, 10*time.Second)
			logError(s.finishPushBatch(c, b, results))
			cancel()
			pending = nil
		}
		if claimed {
			continue
		}
		var timer *time.Timer
		var poll <-chan time.Time
		if active < capacity {
			timer = time.NewTimer(time.Until(nextPoll))
			poll = timer.C
		}
		select {
		case <-ctx.Done():
		case done := <-ready:
			active--
			pending = append(pending, done)
		case <-poll:
		}
		if timer != nil {
			timer.Stop()
		}
	}
	// The buffered channel lets every provider exit even during cancellation.
	for active > 0 {
		<-ready
		active--
	}
}
