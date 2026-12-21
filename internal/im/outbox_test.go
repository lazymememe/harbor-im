package im

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/segmentio/kafka-go"
)

// A per-test database/sql driver injects failures at the durable claim and
// completion boundaries. Actual MySQL locking is covered by testOutboxBatch.
type outboxTestDB struct {
	mu         sync.Mutex
	rows       [][]driver.Value
	columns    []string
	queries    []outboxTestCall
	execs      []outboxTestCall
	inTx       bool
	committed  bool
	commitErr  error
	finishErr  error
	beginCount int
	queryRows  func(string) ([]string, [][]driver.Value)
}

type outboxTestCall struct {
	query string
	args  []driver.NamedValue
}

type outboxTestConnector struct{ db *outboxTestDB }
type outboxTestDriver struct{ db *outboxTestDB }
type outboxTestConn struct{ db *outboxTestDB }
type outboxTestTx struct{ db *outboxTestDB }
type outboxTestRows struct {
	rows    [][]driver.Value
	columns []string
}

func (c outboxTestConnector) Connect(context.Context) (driver.Conn, error) {
	return &outboxTestConn{c.db}, nil
}

func (c outboxTestConnector) Driver() driver.Driver { return outboxTestDriver(c) }
func (d outboxTestDriver) Open(string) (driver.Conn, error) {
	return &outboxTestConn{d.db}, nil
}

func (c *outboxTestConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected prepared statement")
}

func (c *outboxTestConn) Close() error { return nil }
func (c *outboxTestConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *outboxTestConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	c.db.mu.Lock()
	defer c.db.mu.Unlock()
	c.db.inTx = true
	c.db.beginCount++
	return outboxTestTx{c.db}, nil
}

func (c *outboxTestConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.db.mu.Lock()
	defer c.db.mu.Unlock()
	c.db.queries = append(c.db.queries, outboxTestCall{query, append([]driver.NamedValue(nil), args...)})
	if c.db.queryRows != nil {
		columns, rows := c.db.queryRows(query)
		return &outboxTestRows{rows: rows, columns: columns}, nil
	}
	return &outboxTestRows{rows: append([][]driver.Value(nil), c.db.rows...), columns: c.db.columns}, nil
}

func (c *outboxTestConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.db.mu.Lock()
	defer c.db.mu.Unlock()
	c.db.execs = append(c.db.execs, outboxTestCall{query, append([]driver.NamedValue(nil), args...)})
	if !c.db.inTx && c.db.finishErr != nil {
		return nil, c.db.finishErr
	}
	return driver.RowsAffected(1), nil
}

func (tx outboxTestTx) Commit() error {
	tx.db.mu.Lock()
	defer tx.db.mu.Unlock()
	tx.db.inTx = false
	tx.db.committed = tx.db.commitErr == nil
	return tx.db.commitErr
}

func (tx outboxTestTx) Rollback() error {
	tx.db.mu.Lock()
	defer tx.db.mu.Unlock()
	tx.db.inTx = false
	return nil
}

func (r *outboxTestRows) Columns() []string {
	if r.columns != nil {
		return r.columns
	}
	return []string{"id", "user_id", "event_seq", "attempts"}
}

func (*outboxTestRows) Close() error { return nil }
func (r *outboxTestRows) Next(dest []driver.Value) error {
	if len(r.rows) == 0 {
		return io.EOF
	}
	copy(dest, r.rows[0])
	r.rows = r.rows[1:]
	return nil
}

type outboxTestWriter struct {
	publish func(context.Context, []kafka.Message) error
}

func (w outboxTestWriter) WriteMessages(ctx context.Context, messages ...kafka.Message) error {
	return w.publish(ctx, messages)
}

func (outboxTestWriter) Close() error { return nil }

func outboxTestService(t *testing.T, db *outboxTestDB, publish func(context.Context, []kafka.Message) error) *Service {
	t.Helper()
	sqlDB := sql.OpenDB(outboxTestConnector{db})
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { sqlDB.Close() })
	return &Service{
		DB:      sqlDB,
		Config:  Config{Namespace: "outbox-test"},
		Metrics: newMetrics(),
		kafka:   &KafkaEvents{namespace: "outbox-test", writer: outboxTestWriter{publish}},
	}
}

func TestOutboxBatchPublishesAfterClaimCommit(t *testing.T) {
	db := &outboxTestDB{}
	for i := int64(1); i <= outboxBatchSize; i++ {
		db.rows = append(db.rows, []driver.Value{i, i + 100, i + 200, int64(0)})
	}
	calls := 0
	s := outboxTestService(t, db, func(ctx context.Context, messages []kafka.Message) error {
		calls++
		if !db.committed || db.inTx {
			t.Fatal("Kafka IO ran before the claim transaction committed")
		}
		if _, ok := ctx.Deadline(); !ok || len(messages) != outboxBatchSize {
			t.Fatal("missing deadline or incomplete batch", len(messages))
		}
		for i, msg := range messages {
			var h EventHint
			if err := json.Unmarshal(msg.Value, &h); err != nil || h.Namespace != "outbox-test" || h.UserID != int64(i+101) || h.Cursor != int64(i+201) {
				t.Fatal("event hint identity changed", h, err)
			}
		}
		return nil
	})
	if worked, err := s.WorkOutbox(context.Background()); !worked || err != nil {
		t.Fatal(worked, err)
	}
	if calls != 1 || len(db.queries) != 1 || len(db.execs) != 2 {
		t.Fatalf("64 tasks should use one claim query, one claim UPDATE, one publish and one finish UPDATE: publish=%d query=%d exec=%d", calls, len(db.queries), len(db.execs))
	}
	q := db.queries[0]
	if !strings.Contains(q.query, "FOR UPDATE SKIP LOCKED") || len(q.args) != 1 || q.args[0].Value != int64(outboxBatchSize) {
		t.Fatal("claim is not bounded or does not skip locked rows", q)
	}
	claim, finish := db.execs[0], db.execs[1]
	if !strings.Contains(finish.query, "status='processing' AND lease_token=? AND id IN (") || claim.args[0].Value == "" || claim.args[0].Value != finish.args[0].Value {
		t.Fatal("completion is not fenced to the claimed generation")
	}
	if len(finish.args) != outboxBatchSize+1 || outboxCounter(t, s.Metrics.KafkaPublished) != outboxBatchSize {
		t.Fatal("completion lost rows or counters count batches instead of tasks")
	}
}

func TestOutboxBatchEmptyAndExhausted(t *testing.T) {
	for _, exhausted := range []bool{false, true} {
		t.Run(map[bool]string{false: "empty", true: "exhausted"}[exhausted], func(t *testing.T) {
			db := &outboxTestDB{}
			if exhausted {
				db.rows = [][]driver.Value{{int64(1), int64(2), int64(3), int64(12)}}
			}
			s := outboxTestService(t, db, func(context.Context, []kafka.Message) error {
				t.Fatal("published an empty/exhausted batch")
				return nil
			})
			if worked, err := s.WorkOutbox(context.Background()); worked != exhausted || err != nil {
				t.Fatal(worked, err)
			}
			if exhausted && (len(db.execs) != 1 || !strings.Contains(db.execs[0].query, "attempts_exhausted")) {
				t.Fatal("exhausted tasks were not retired")
			}
		})
	}
}

func TestOutboxBatchPartialPublishRetriesEveryTask(t *testing.T) {
	db := &outboxTestDB{rows: [][]driver.Value{{int64(1), int64(10), int64(20), int64(0)}, {int64(2), int64(10), int64(21), int64(11)}}}
	s := outboxTestService(t, db, func(_ context.Context, messages []kafka.Message) error {
		if len(messages) != 2 {
			t.Fatal("partial batch should publish immediately")
		}
		return kafka.WriteErrors{nil, errors.New("second record failed")}
	})
	if worked, err := s.WorkOutbox(context.Background()); !worked || err != nil {
		t.Fatal(worked, err)
	}
	finish := db.execs[len(db.execs)-1]
	if strings.Contains(finish.query, "status='done'") || !strings.Contains(finish.query, "CASE WHEN attempts>=?") || !strings.Contains(finish.query, "TIMESTAMPADD") || len(finish.args) != 4 || finish.args[0].Value != int64(12) || finish.args[2].Value != int64(1) || finish.args[3].Value != int64(2) {
		t.Fatal("uncertain batch was not retried/failed per task with bounded delay", finish)
	}
	if outboxCounter(t, s.Metrics.KafkaPublished) != 0 || outboxCounter(t, s.Metrics.KafkaErrors) != 2 || outboxCounter(t, s.Metrics.Failures) != 2 {
		t.Fatal("partial success was reported as confirmed publication")
	}
}

func TestOutboxBatchClaimCommitFailureDoesNotPublish(t *testing.T) {
	want := errors.New("claim commit failed")
	db := &outboxTestDB{rows: [][]driver.Value{{int64(1), int64(2), int64(3), int64(0)}}, commitErr: want}
	s := outboxTestService(t, db, func(context.Context, []kafka.Message) error {
		t.Fatal("published before obtaining durable leases")
		return nil
	})
	if worked, err := s.WorkOutbox(context.Background()); worked || !errors.Is(err, want) {
		t.Fatal(worked, err)
	}
}

func TestOutboxBatchFinishFailureIsReturned(t *testing.T) {
	want := errors.New("completion write failed")
	db := &outboxTestDB{rows: [][]driver.Value{{int64(1), int64(2), int64(3), int64(0)}}, finishErr: want}
	s := outboxTestService(t, db, func(context.Context, []kafka.Message) error { return nil })
	if worked, err := s.WorkOutbox(context.Background()); !worked || !errors.Is(err, want) {
		t.Fatal("completion failure must leave leases recoverable and surface the error", worked, err)
	}
}

func outboxCounter(t *testing.T, c prometheus.Counter) float64 {
	t.Helper()
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.Counter.GetValue()
}
