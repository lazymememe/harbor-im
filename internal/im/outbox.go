package im

import (
	"context"
	"database/sql"
	"strings"
	"time"
)

// Bound the number of leased tasks, SQL parameters and Kafka records per
// worker iteration. A partial batch is dispatched immediately, without waiting
// for more arrivals. The existing worker pool bounds concurrent batches.
const outboxBatchSize = 64

type outboxBatch struct {
	token  string
	leases []Lease
	found  bool // exhausted rows also count as work, so the queue keeps draining
}

func outboxIDs(ids []int64) (string, []any) {
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	return strings.TrimSuffix(strings.Repeat("?,", len(ids)), ","), args
}

// The transaction ends before Kafka IO starts. SKIP LOCKED lets other workers
// claim different rows, while a new token fences any expired previous owner.
func (s *Service) claimOutboxBatch(ctx context.Context) (outboxBatch, error) {
	v, err := s.transact(ctx, sql.LevelReadCommitted, func(t *Tx) any {
		rows := t.rows("SELECT id,user_id,event_seq,attempts FROM outbox WHERE (status='pending' AND available_at<=UTC_TIMESTAMP(6)) OR (status='processing' AND lease_until<=UTC_TIMESTAMP(6)) ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED", outboxBatchSize)
		b := outboxBatch{found: len(rows) != 0}
		var eligible, exhausted []int64
		for _, r := range rows {
			if number(r["attempts"]) >= OutboxQueue.maxAttempts() {
				exhausted = append(exhausted, number(r["id"]))
				continue
			}
			eligible = append(eligible, number(r["id"]))
			b.leases = append(b.leases, Lease{
				Kind:     OutboxQueue,
				ID:       number(r["id"]),
				Attempts: number(r["attempts"]) + 1,
				UserID:   number(r["user_id"]),
				EventSeq: number(r["event_seq"]),
			})
		}
		if len(exhausted) != 0 {
			where, args := outboxIDs(exhausted)
			t.exec("UPDATE outbox SET status='failed',lease_token='',lease_until=NULL,last_error='attempts_exhausted' WHERE id IN ("+where+")", args...)
		}
		if len(eligible) != 0 {
			b.token = id()
			where, ids := outboxIDs(eligible)
			args := append([]any{b.token, time.Now().UTC().Add(taskLease)}, ids...)
			t.exec("UPDATE outbox SET status='processing',attempts=attempts+1,lease_token=?,lease_until=? WHERE id IN ("+where+")", args...)
			for i := range b.leases {
				b.leases[i].Token = b.token
			}
		}
		return b
	})
	if err != nil {
		return outboxBatch{}, err
	}
	return v.(outboxBatch), nil
}

// One statement completes only rows still owned by this batch. On any Kafka
// error (including partial success), retry all rows: duplicates are safe hints,
// whereas treating an uncertain record as done could lose its notification.
func (s *Service) finishOutboxBatch(ctx context.Context, b outboxBatch, published bool) error {
	if len(b.leases) == 0 {
		return nil
	}
	ids := make([]int64, len(b.leases))
	for i, l := range b.leases {
		ids[i] = l.ID
	}
	where, idsArgs := outboxIDs(ids)
	set := "status='done',last_error=''"
	var args []any
	if !published {
		set = "status=CASE WHEN attempts>=? THEN 'failed' ELSE 'pending' END,last_error='kafka_publish_failed',available_at=TIMESTAMPADD(SECOND,LEAST(3600,POW(2,LEAST(attempts,12))),UTC_TIMESTAMP(6))"
		args = append(args, OutboxQueue.maxAttempts())
	}
	args = append(args, b.token)
	args = append(args, idsArgs...)
	_, err := s.DB.ExecContext(ctx, "UPDATE outbox SET "+set+",lease_token='',lease_until=NULL WHERE status='processing' AND lease_token=? AND id IN ("+where+")", args...)
	return err
}

// WorkOutbox handles up to outboxBatchSize tasks per call. Its bool reports
// whether rows were handled, rather than whether Kafka publication succeeded.
func (s *Service) WorkOutbox(ctx context.Context) (bool, error) {
	b, err := s.claimOutboxBatch(ctx)
	if err != nil || len(b.leases) == 0 {
		return b.found, err
	}
	hints := make([]EventHint, 0, len(b.leases))
	for _, l := range b.leases {
		hints = append(hints, EventHint{Namespace: s.Config.Namespace, UserID: l.UserID, Cursor: l.EventSeq})
	}
	err = s.publishOutboxHints(ctx, hints)
	return true, s.finishOutboxBatch(ctx, b, err == nil)
}

func (s *Service) publishOutboxHints(ctx context.Context, hints []EventHint) error {
	sendCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	err := s.kafka.PublishBatch(sendCtx, hints)
	cancel()
	count := float64(len(hints))
	if err != nil {
		s.Metrics.Failures.Add(count)
		s.Metrics.KafkaErrors.Add(count)
	} else {
		s.Metrics.KafkaPublished.Add(count)
	}
	return err
}
