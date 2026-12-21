package im

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/segmentio/kafka-go"
)

// Opt-in, bounded benchmark against a dedicated real MySQL database. Kafka is
// an immediate successful ACK so this measures Outbox SQL and dispatch, not Kafka.
func TestOutboxPerformance(t *testing.T) {
	if os.Getenv("HARBOR_OUTBOX_BENCH") != "1" {
		t.Skip("set HARBOR_OUTBOX_BENCH=1 with a dedicated harbor_outbox_test database")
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
	s := &Service{DB: db, Config: Config{Namespace: "outbox-bench"}, Metrics: newMetrics()}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"outbox", "events", "users"} {
		if _, err := db.ExecContext(ctx, "DELETE FROM "+table); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 128; i++ {
		if _, err := db.ExecContext(ctx, "INSERT INTO users(id,username,password_hash,display_name) VALUES(?,?,?,?)", i, fmt.Sprint("bench", i), "unused", "bench"); err != nil {
			t.Fatal(err)
		}
	}
	var published atomic.Int64
	s.kafka = &KafkaEvents{namespace: s.Config.Namespace, writer: outboxTestWriter{func(_ context.Context, messages []kafka.Message) error {
		published.Add(int64(len(messages)))
		return nil
	}}}
	mode := os.Getenv("OUTBOX_BENCH_MODE")
	if mode == "direct" {
		s.Config.OutboxConcurrency = 2
		s.Config.GRPCSecret = strings.Repeat("b", 32)
		server := httptest.NewServer(s.WorkerHandler())
		defer server.Close()
		s.Config.OutboxWorkerURL = server.URL + "/internal/outbox"
		if err := s.initOutboxDirect(); err != nil {
			t.Fatal(err)
		}
		defer s.directOutbox.client.CloseIdleConnections()
	}
	for _, size := range []int{2, 64} {
		for round := 0; round < 4; round++ {
			counts.queries.Store(0)
			counts.execs.Store(0)
			counts.transactions.Store(0)
			published.Store(0)
			var wg sync.WaitGroup
			latencies := make(chan float64, 40)
			errs := make(chan error, 2)
			started := time.Now()
			for worker := 0; worker < 2; worker++ {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					users := make([]int64, size)
					for i := range users {
						users[i] = int64(worker*64 + i + 1)
					}
					for j := 0; j < 20; j++ {
						begin := time.Now()
						_, err := s.transact(ctx, sql.LevelReadCommitted, func(tx *Tx) any {
							tx.emit(users, "message.created", M{"conversation_id": worker + 1, "seq": j + 1})
							return nil
						})
						if err == nil {
							if mode == "direct" {
								select {
								case batch := <-s.directOutbox.queue:
									err = s.sendOutboxDirect(ctx, batch)
								case <-ctx.Done():
									err = ctx.Err()
								}
							} else {
								_, err = s.WorkOutbox(ctx)
							}
						}
						if err != nil {
							errs <- err
							return
						}
						latencies <- float64(time.Since(begin).Microseconds()) / 1000
					}
				}(worker)
			}
			wg.Wait()
			elapsed := time.Since(started)
			close(errs)
			close(latencies)
			for err := range errs {
				t.Fatal(err)
			}
			// Concurrent claims can consume another producer's batch; drain leftovers.
			for published.Load() < int64(40*size) {
				if worked, err := s.WorkOutbox(ctx); err != nil || !worked {
					t.Fatal("undrained tasks", worked, err)
				}
			}
			values := make([]float64, 0, 40)
			for value := range latencies {
				values = append(values, value)
			}
			sort.Float64s(values)
			var done int
			if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM outbox WHERE status='done'").Scan(&done); err != nil || done != 40*size {
				t.Fatal("completion mismatch", done, err)
			}
			// round zero warms caches; only the next three rounds are compared.
			result := M{
				"round":            round,
				"warmup":           round == 0,
				"batch_size":       size,
				"concurrency":      2,
				"batches":          40,
				"tasks":            published.Load(),
				"seconds":          elapsed.Seconds(),
				"tasks_per_second": float64(40*size) / elapsed.Seconds(),
				"batch_p50_ms":     values[len(values)/2],
				"batch_p95_ms":     values[38],
				"queries":          counts.queries.Load() - 1,
				"execs":            counts.execs.Load(),
				"transactions":     counts.transactions.Load(),
			}
			b, _ := json.Marshal(result)
			t.Log("OUTBOX_BENCH " + string(b))
			if _, err := db.ExecContext(ctx, "DELETE FROM outbox"); err != nil {
				t.Fatal(err)
			}
			if _, err := db.ExecContext(ctx, "DELETE FROM events"); err != nil {
				t.Fatal(err)
			}
		}
	}
}
