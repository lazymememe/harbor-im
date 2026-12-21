package im

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/segmentio/kafka-go"
)

// Called immediately after TestIntegration resets the dedicated harbor_test
// database, before any other queue workers start. Kafka responses are injected;
// leases, SKIP LOCKED, retries and completion execute against real MySQL.
func testOutboxBatch(t *testing.T, service *Service) {
	ctx := context.Background()
	const uid int64 = 9007199254740001
	var initial int
	if err := service.DB.QueryRow("SELECT COUNT(*) FROM outbox").Scan(&initial); err != nil || initial != 0 {
		t.Fatal("requires the freshly reset isolated queue", initial, err)
	}
	seed := func(t *testing.T, attempts []int64) {
		t.Helper()
		var values []string
		var args []any
		for i, n := range attempts {
			values = append(values, "(?,?,?)")
			args = append(args, uid, int64(i+1), n)
		}
		if _, err := service.DB.Exec("INSERT INTO outbox(user_id,event_seq,attempts) VALUES "+strings.Join(values, ","), args...); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if _, err := service.DB.Exec("DELETE FROM outbox WHERE user_id=?", uid); err != nil {
				t.Error(err)
			}
		})
	}
	worker := func(publish func(context.Context, []kafka.Message) error) *Service {
		return &Service{
			DB:      service.DB,
			Config:  service.Config,
			Metrics: newMetrics(),
			kafka:   &KafkaEvents{namespace: service.Config.Namespace, writer: outboxTestWriter{publish}},
		}
	}
	count := func(t *testing.T, status string) int {
		t.Helper()
		var n int
		if err := service.DB.QueryRow("SELECT COUNT(*) FROM outbox WHERE user_id=? AND status=?", uid, status).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	t.Run("BoundedBatchesDrainEveryTask", func(t *testing.T) {
		seed(t, make([]int64, outboxBatchSize*2+2))
		seen := map[int64]bool{}
		var sizes []int
		s := worker(func(_ context.Context, messages []kafka.Message) error {
			sizes = append(sizes, len(messages))
			for _, msg := range messages {
				var hint EventHint
				if err := json.Unmarshal(msg.Value, &hint); err != nil || hint.UserID != uid || seen[hint.Cursor] {
					t.Fatal("wrong/duplicate hint", hint, err)
				}
				seen[hint.Cursor] = true
			}
			return nil
		})
		for i := 0; i < 3; i++ {
			if worked, err := s.WorkOutbox(ctx); !worked || err != nil {
				t.Fatal(worked, err)
			}
		}
		if worked, err := s.WorkOutbox(ctx); worked || err != nil {
			t.Fatal("empty queue was not drained", worked, err)
		}
		if len(sizes) != 3 || sizes[0] != outboxBatchSize || sizes[1] != outboxBatchSize || sizes[2] != 2 || len(seen) != outboxBatchSize*2+2 || count(t, "done") != len(seen) {
			t.Fatal("missing tasks or batch bound exceeded", sizes, len(seen))
		}
	})
	t.Run("PartialFailureRetriesAndHonorsAttemptLimit", func(t *testing.T) {
		seed(t, []int64{0, 11, 12})
		s := worker(func(_ context.Context, messages []kafka.Message) error {
			if len(messages) != 2 {
				t.Fatal("exhausted row reached Kafka", len(messages))
			}
			return kafka.WriteErrors{nil, errors.New("uncertain second record")}
		})
		if worked, err := s.WorkOutbox(ctx); !worked || err != nil {
			t.Fatal(worked, err)
		}
		rows, err := service.DB.Query("SELECT event_seq,status,attempts,last_error,lease_token,lease_until IS NULL,TIMESTAMPDIFF(MICROSECOND,UTC_TIMESTAMP(6),available_at) FROM outbox WHERE user_id=? ORDER BY event_seq", uid)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		for seq := int64(1); seq <= 3; seq++ {
			var gotSeq, attempts, delay int64
			var status, reason, token string
			var cleared bool
			if !rows.Next() {
				t.Fatal("missing retry row")
			}
			if err := rows.Scan(&gotSeq, &status, &attempts, &reason, &token, &cleared, &delay); err != nil {
				t.Fatal(err)
			}
			if gotSeq != seq || token != "" || !cleared {
				t.Fatal("retry did not clear leases", seq, token, cleared)
			}
			if seq == 1 && (status != "pending" || attempts != 1 || reason != "kafka_publish_failed" || delay <= 0 || delay > 2_000_000) {
				t.Fatal("wrong initial backoff", status, attempts, reason, delay)
			}
			if seq == 2 && (status != "failed" || attempts != 12 || reason != "kafka_publish_failed" || delay <= 3_590_000_000 || delay > 3_600_000_000) {
				t.Fatal("final attempt did not exhaust with capped backoff", status, attempts, reason, delay)
			}
			if seq == 3 && (status != "failed" || attempts != 12 || reason != "attempts_exhausted") {
				t.Fatal("exhausted task was retried", status, attempts, reason)
			}
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		rows.Close()
		if _, err = service.DB.Exec("UPDATE outbox SET available_at=UTC_TIMESTAMP(6)-INTERVAL 1 SECOND WHERE user_id=? AND event_seq=1", uid); err != nil {
			t.Fatal(err)
		}
		s.kafka.writer = outboxTestWriter{func(_ context.Context, messages []kafka.Message) error {
			if len(messages) != 1 {
				t.Fatal("unexpected retry batch", len(messages))
			}
			return nil
		}}
		if worked, err := s.WorkOutbox(ctx); !worked || err != nil || count(t, "done") != 1 || count(t, "failed") != 2 {
			t.Fatal("pending task did not recover", worked, err)
		}
	})
	t.Run("ReclaimedRowRejectsStaleBatchCompletion", func(t *testing.T) {
		seed(t, []int64{0, 0, 0})
		old, err := service.claimOutboxBatch(ctx)
		if err != nil || len(old.leases) != 3 {
			t.Fatal(old, err)
		}
		if _, err = service.DB.Exec("UPDATE outbox SET lease_until=UTC_TIMESTAMP(6)-INTERVAL 1 SECOND WHERE id=?", old.leases[0].ID); err != nil {
			t.Fatal(err)
		}
		current, err := service.claimOutboxBatch(ctx)
		if err != nil || len(current.leases) != 1 || current.token == old.token || current.leases[0].ID != old.leases[0].ID {
			t.Fatal("expired row was not reclaimed independently", current, err)
		}
		for _, published := range []bool{true, false} {
			if err = service.finishOutboxBatch(ctx, old, published); err != nil {
				t.Fatal(err)
			}
		}
		var token string
		if err := service.DB.QueryRow("SELECT lease_token FROM outbox WHERE id=? AND status='processing'", current.leases[0].ID).Scan(&token); err != nil || token != current.token || count(t, "done") != 2 {
			t.Fatal("old worker overwrote reclaimed lease", token, err)
		}
		if err := service.finishOutboxBatch(ctx, current, true); err != nil || count(t, "done") != 3 {
			t.Fatal("current owner could not finish", err)
		}
	})
	t.Run("ConcurrentBatchesHaveDisjointOwners", func(t *testing.T) {
		seed(t, make([]int64, outboxBatchSize*2+2))
		batches := make(chan outboxBatch, 4)
		errs := make(chan error, 4)
		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				b, err := service.claimOutboxBatch(ctx)
				if err != nil {
					errs <- err
				} else {
					batches <- b
				}
			}()
		}
		wg.Wait()
		close(batches)
		close(errs)
		for err := range errs {
			t.Error(err)
		}
		seen := map[int64]bool{}
		for b := range batches {
			if len(b.leases) > outboxBatchSize {
				t.Fatal("batch limit exceeded")
			}
			for _, l := range b.leases {
				if seen[l.ID] || l.Token == "" {
					t.Fatal("duplicate owner or empty lease token", l)
				}
				seen[l.ID] = true
			}
		}
		if len(seen) != outboxBatchSize*2+2 || count(t, "processing") != len(seen) {
			t.Fatal("concurrent workers did not claim all eligible rows", len(seen))
		}
	})
}
