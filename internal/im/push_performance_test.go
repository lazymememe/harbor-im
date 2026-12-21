package im

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

// Count calls on the actual MySQL connections used by the workers; observation
// queries use a separate, uncounted pool. interpolateParams avoids prepare fallback.
type pushSQLCounts struct{ queries, execs, transactions atomic.Int64 }
type pushCountConnector struct {
	driver.Connector
	counts *pushSQLCounts
}

type pushCountConn struct {
	driver.Conn
	counts *pushSQLCounts
}

func (c pushCountConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return pushCountConn{conn, c.counts}, nil
}

func (c pushCountConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	c.counts.queries.Add(1)
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, q, args)
}

func (c pushCountConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	c.counts.execs.Add(1)
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, q, args)
}

func (c pushCountConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	c.counts.transactions.Add(1)
	return c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
}

type pushErrorHandler struct {
	slog.Handler
	errors *atomic.Int64
}

func (h pushErrorHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Level >= slog.LevelError {
		h.errors.Add(1)
	}
	return h.Handler.Handle(ctx, r)
}

func pushTestService(t *testing.T) *Service {
	t.Helper()
	c := LoadConfig()
	if !strings.Contains(c.DSN, "/harbor_push_test?") {
		t.Fatal("requires isolated harbor_push_test database")
	}
	c.Namespace = "push-test-" + id()
	c.PushConcurrency = 8
	s, err := Open(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	if err = s.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	return s
}

func pushExec(t *testing.T, db *sql.DB, q string, args ...any) {
	t.Helper()
	if _, err := db.Exec(q, args...); err != nil {
		t.Fatal(err)
	}
}

// Opt-in integration benchmark: real MySQL claims/authorization/completions,
// real Redis online checks, LocalProvider persistence plus cancellable delays.
func TestPushPerformance(t *testing.T) {
	if os.Getenv("HARBOR_PUSH_BENCH") != "1" {
		t.Skip("run scripts/bench-push.sh")
	}
	s := pushTestService(t)
	cfg, err := mysql.ParseDSN(s.Config.DSN)
	if err != nil {
		t.Fatal(err)
	}
	cfg.InterpolateParams = true
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}
	counts := &pushSQLCounts{}
	s.DB.Close()
	s.DB = sql.OpenDB(pushCountConnector{connector, counts})
	s.DB.SetMaxOpenConns(32)
	s.DB.SetMaxIdleConns(16)
	observer, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Close()
	pushExec(t, observer, "DELETE FROM local_notifications")
	pushExec(t, observer, "DELETE FROM push_jobs")
	a, b := user(t, s), user(t, s)
	cid := direct(t, s, a, b)
	call(t, s, b, "device.push", UpdatePushTokenCommand{PushToken: "local"})
	const n = 1024
	for i := 0; i < n; i++ {
		send(t, s, a, cid, fmt.Sprintf("push benchmark %d", i))
	}
	var ids []int64
	rows, err := observer.Query("SELECT id FROM push_jobs WHERE session_id=? ORDER BY id", b.sid)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id int64
		if err = rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	if len(ids) != n {
		t.Fatal("fixture size", len(ids))
	}
	originalHandler := s.Log.Handler()
	scenarios := []string{"local", "delay_10ms", "mixed_1_50ms"}
	for _, scenario := range scenarios {
		for repeat := 0; repeat < 3; repeat++ {
			modes := []string{"single", "batch"}
			if repeat%2 == 1 {
				modes = []string{"batch", "single"}
			}
			for _, mode := range modes {
				pushExec(t, observer, "DELETE FROM local_notifications")
				pushExec(t, observer, "UPDATE push_jobs SET status='pending',attempts=0,lease_token='',lease_until=NULL,available_at=UTC_TIMESTAMP(6),last_error='' WHERE session_id=?", b.sid)
				var active, peak, workerErrors atomic.Int64
				s.Log = slog.New(pushErrorHandler{originalHandler, &workerErrors})
				var mu sync.Mutex
				seen := map[int64]int{}
				completions := map[int64]float64{}
				var start time.Time
				p := pushFunc(func(ctx context.Context, n Notification) error {
					cur := active.Add(1)
					defer active.Add(-1)
					for prev := peak.Load(); cur > prev; prev = peak.Load() {
						if peak.CompareAndSwap(prev, cur) {
							break
						}
					}
					delay := time.Duration(0)
					switch scenario {
					case "delay_10ms":
						delay = 10 * time.Millisecond
					case "mixed_1_50ms":
						delay = time.Millisecond
						if (n.JobID-ids[0])%8 == 0 {
							delay = 50 * time.Millisecond
						}
					}
					if delay > 0 {
						timer := time.NewTimer(delay)
						defer timer.Stop()
						select {
						case <-ctx.Done():
							return ctx.Err()
						case <-timer.C:
						}
					}
					mu.Lock()
					seen[n.JobID]++
					mu.Unlock()
					return (LocalProvider{DB: s.DB}).Send(ctx, n)
				})
				// Both modes use the production scheduling loop. Count non-cancellation
				// errors via a wrapper, rather than hiding errors in log output.
				run := func(ctx context.Context) {
					if mode == "single" {
						s.runQueue(ctx, "push-bench", 8, func(c context.Context) (bool, error) {
							worked, e := s.benchmarkPushSingle(c, p)
							if e != nil && ctx.Err() == nil {
								workerErrors.Add(1)
							}
							return worked, e
						})
					} else {
						s.runPushQueue(ctx, p)
					}
				}
				// Warm DB and Redis connections outside measurement.
				if err = s.Redis.Ping(context.Background()).Err(); err != nil {
					t.Fatal(err)
				}
				runtime.GC()
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				counts.queries.Store(0)
				counts.execs.Store(0)
				counts.transactions.Store(0)
				ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
				done := make(chan struct{})
				start = time.Now()
				go func() {
					defer close(done)
					run(ctx)
				}()
				for len(completions) < n && ctx.Err() == nil {
					r, e := observer.QueryContext(ctx, "SELECT id FROM push_jobs WHERE session_id=? AND status='done'", b.sid)
					if e != nil {
						cancel()
						<-done
						t.Fatal(e)
					}
					now := float64(time.Since(start)) / float64(time.Millisecond)
					for r.Next() {
						var id int64
						if e = r.Scan(&id); e != nil {
							r.Close()
							cancel()
							<-done
							t.Fatal(e)
						}
						if _, ok := completions[id]; !ok {
							completions[id] = now
						}
					}
					if e = r.Err(); e != nil {
						r.Close()
						cancel()
						<-done
						t.Fatal(e)
					}
					r.Close()
					if len(completions) < n {
						time.Sleep(2 * time.Millisecond)
					}
				}
				elapsed := time.Since(start)
				cancel()
				<-done
				runtime.ReadMemStats(&after)
				mu.Lock()
				unique := len(seen)
				duplicates := 0
				for _, v := range seen {
					duplicates += v - 1
				}
				mu.Unlock()
				var bad int
				if err = observer.QueryRow("SELECT COUNT(*) FROM push_jobs WHERE session_id=? AND (status<>'done' OR attempts<>1)", b.sid).Scan(&bad); err != nil {
					t.Fatal(err)
				}
				if len(completions) != n || unique != n || duplicates != 0 || bad != 0 || peak.Load() > 8 || workerErrors.Load() != 0 {
					t.Fatalf("incorrect execution done=%d unique=%d duplicates=%d bad=%d peak=%d errors=%d", len(completions), unique, duplicates, bad, peak.Load(), workerErrors.Load())
				}
				latencies := make([]float64, 0, n)
				for _, ms := range completions {
					latencies = append(latencies, ms)
				}
				sort.Float64s(latencies)
				result := map[string]any{
					"scenario":                  scenario,
					"mode":                      mode,
					"repeat":                    repeat + 1,
					"jobs":                      n,
					"drain_ms":                  float64(elapsed) / float64(time.Millisecond),
					"jobs_per_second":           float64(n) / elapsed.Seconds(),
					"completion_p50_ms":         latencies[n/2],
					"completion_p95_ms":         latencies[(n*95+99)/100-1],
					"sql_queries":               counts.queries.Load(),
					"sql_execs":                 counts.execs.Load(),
					"sql_statements":            counts.queries.Load() + counts.execs.Load(),
					"transactions":              counts.transactions.Load(),
					"allocated_bytes":           after.TotalAlloc - before.TotalAlloc,
					"peak_provider_concurrency": peak.Load(),
					"worker_errors":             workerErrors.Load(),
					"duplicates":                duplicates,
				}
				data, _ := json.Marshal(result)
				t.Log("PUSH_BENCH " + string(data))
			}
		}
	}
}
