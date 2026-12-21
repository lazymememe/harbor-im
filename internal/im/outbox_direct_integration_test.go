package im

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/segmentio/kafka-go"
)

// Uses only the explicitly named disposable database, never the development DB.
func TestOutboxDirectIntegration(t *testing.T) {
	if os.Getenv("HARBOR_OUTBOX_TEST") != "1" {
		t.Skip("requires isolated MySQL; see scripts/bench-outbox.sh")
	}
	cfg, err := mysql.ParseDSN(os.Getenv("OUTBOX_TEST_DSN"))
	if err != nil || cfg.DBName != "harbor_outbox_test" {
		t.Fatal("requires isolated harbor_outbox_test", err)
	}
	cfg.ParseTime, cfg.InterpolateParams = true, true
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}
	counts := &pushSQLCounts{}
	db := sql.OpenDB(pushCountConnector{Connector: connector, counts: counts})
	db.SetMaxOpenConns(2)
	defer db.Close()
	observer := sql.OpenDB(connector)
	defer observer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s := &Service{
		DB:      db,
		Metrics: newMetrics(),
		Config:  Config{Namespace: "direct-test", GRPCSecret: strings.Repeat("s", 32), OutboxConcurrency: 2},
	}
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	const uid = 91001
	if _, err := db.ExecContext(ctx, "INSERT INTO users(id,username,password_hash,display_name) VALUES(?,?,?,?)", uid, "outbox_direct_integration", "unused", "test"); err != nil {
		t.Fatal(err)
	}
	defer func() {
		for _, table := range []string{"outbox", "events"} {
			if _, err := observer.Exec("DELETE FROM "+table+" WHERE user_id=?", uid); err != nil {
				t.Error(err)
			}
		}
		if _, err := observer.Exec("DELETE FROM users WHERE id=?", uid); err != nil {
			t.Error(err)
		}
	}()
	var publishFailure atomic.Bool
	var publications atomic.Int64
	s.kafka = &KafkaEvents{namespace: s.Config.Namespace, writer: outboxTestWriter{func(_ context.Context, messages []kafka.Message) error {
		publications.Add(int64(len(messages)))
		if publishFailure.Load() {
			return errors.New("injected Kafka failure")
		}
		return nil
	}}}
	server := httptest.NewServer(s.WorkerHandler())
	defer server.Close()
	s.Config.OutboxWorkerURL = server.URL + "/internal/outbox"
	if err := s.initOutboxDirect(); err != nil {
		t.Fatal(err)
	}
	defer s.directOutbox.client.CloseIdleConnections()
	emit := func() outboxDirectBatch {
		t.Helper()
		_, err := s.transact(ctx, sql.LevelReadCommitted, func(tx *Tx) any {
			tx.emit([]int64{uid}, "message.created", M{"seq": 1})
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case batch := <-s.directOutbox.queue:
			return batch
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return outboxDirectBatch{}
		}
	}
	state := func(batch outboxDirectBatch, want string, attempts int64, token string) {
		t.Helper()
		var status, gotToken string
		var gotAttempts int64
		if err := observer.QueryRowContext(ctx, "SELECT status,attempts,lease_token FROM outbox WHERE user_id=? AND event_seq=?", uid, batch.Tasks[0].Cursor).Scan(&status, &gotAttempts, &gotToken); err != nil || status != want || gotAttempts != attempts || gotToken != token {
			t.Fatal("unexpected durable state", status, gotAttempts, gotToken, err)
		}
	}
	expire := func(batch outboxDirectBatch) {
		t.Helper()
		if _, err := observer.ExecContext(ctx, "UPDATE outbox SET available_at=UTC_TIMESTAMP(6)-INTERVAL 1 SECOND,lease_until=UTC_TIMESTAMP(6)-INTERVAL 1 SECOND WHERE user_id=? AND event_seq=?", uid, batch.Tasks[0].Cursor); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("DirectHTTPCompletesWithNoReadAndDuplicateIsSafe", func(t *testing.T) {
		batch := emit()
		state(batch, "processing", 1, batch.Token)
		if worked, err := s.WorkOutbox(ctx); worked || err != nil {
			t.Fatal("poller stole initial lease", worked, err)
		}
		counts.queries.Store(0)
		counts.execs.Store(0)
		counts.transactions.Store(0)
		if err := s.sendOutboxDirect(ctx, batch); err != nil {
			t.Fatal(err)
		}
		if counts.queries.Load() != 0 || counts.execs.Load() != 1 || counts.transactions.Load() != 0 {
			t.Fatal("fast path queried/claimed the task")
		}
		state(batch, "done", 1, "")
		if err := s.sendOutboxDirect(ctx, batch); err != nil {
			t.Fatal(err)
		}
		state(batch, "done", 1, "")
	})
	t.Run("StaleDirectCompletionCannotOverwriteReclaimedLease", func(t *testing.T) {
		batch := emit()
		expire(batch)
		reclaimed, err := s.claimOutboxBatch(ctx)
		if err != nil || len(reclaimed.leases) != 1 {
			t.Fatal("reclaim failed", reclaimed, err)
		}
		if err := s.sendOutboxDirect(ctx, batch); err != nil {
			t.Fatal(err)
		}
		state(batch, "processing", 2, reclaimed.token)
		if err := s.finishOutboxBatch(ctx, reclaimed, true); err != nil {
			t.Fatal(err)
		}
		state(batch, "done", 2, "")
	})
	t.Run("PublishFailureBacksOffAndRecovers", func(t *testing.T) {
		batch := emit()
		publishFailure.Store(true)
		if err := s.sendOutboxDirect(ctx, batch); err == nil {
			t.Fatal("publication failure hidden")
		}
		state(batch, "pending", 1, "")
		if worked, err := s.WorkOutbox(ctx); worked || err != nil {
			t.Fatal("retry ignored backoff", worked, err)
		}
		publishFailure.Store(false)
		expire(batch)
		if worked, err := s.WorkOutbox(ctx); !worked || err != nil {
			t.Fatal("retry did not recover", worked, err)
		}
		state(batch, "done", 2, "")
	})
	t.Run("LostHandoffRecoversAfterLeaseExpiry", func(t *testing.T) {
		batch := emit() // Deliberately discard the in-memory handoff.
		expire(batch)
		before := publications.Load()
		if worked, err := s.WorkOutbox(ctx); !worked || err != nil {
			t.Fatal(worked, err)
		}
		if publications.Load() != before+1 {
			t.Fatal("lost task not published")
		}
		state(batch, "done", 2, "")
	})
	t.Run("BackgroundDispatcherAndUnavailableWorker", func(t *testing.T) {
		// Exercise the actual bounded dispatcher, including HTTP failure fallback.
		reject := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }))
		defer reject.Close()
		s.Config.OutboxWorkerURL = reject.URL
		batch := emit()
		s.directOutbox.queue <- batch
		runCtx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.runOutboxDirect(runCtx)
		}()
		eventually(t, func() bool { return outboxCounter(t, s.Metrics.OutboxDirectFallback) == 1 })
		stop()
		<-done
		state(batch, "processing", 1, batch.Token)
		expire(batch)
		if worked, err := s.WorkOutbox(ctx); !worked || err != nil {
			t.Fatal(worked, err)
		}
		state(batch, "done", 2, "")
		// Restore a healthy worker and verify an automatically dispatched task.
		s.Config.OutboxWorkerURL = server.URL + "/internal/outbox"
		batch = emit()
		s.directOutbox.queue <- batch
		runCtx, stop = context.WithCancel(ctx)
		done = make(chan struct{})
		go func() {
			defer close(done)
			s.runOutboxDirect(runCtx)
		}()
		eventually(t, func() bool {
			var status string
			return observer.QueryRowContext(ctx, "SELECT status FROM outbox WHERE user_id=? AND event_seq=?", uid, batch.Tasks[0].Cursor).Scan(&status) == nil && status == "done"
		})
		stop()
		<-done
		state(batch, "done", 1, "")
	})
}
