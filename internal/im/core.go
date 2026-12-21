package im

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

type M map[string]any

// Fault describes a public error without exposing internal failure details.
type Fault struct {
	Status  int    `json:"-"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (f *Fault) Error() string          { return f.Code + ": " + f.Message }
func fail(status int, code, msg string) { panic(&Fault{Status: status, Code: code, Message: msg}) }
func require(ok bool, status int, code, msg string) {
	if !ok {
		fail(status, code, msg)
	}
}

type dbAbort struct{ err error }

func must(err error) {
	if err != nil {
		panic(dbAbort{err: err})
	}
}

// Unit-of-work helpers abort on any SQL failure. Only runTx catches this private
// sentinel, always rolls back, and never returns a partially successful result.
type Tx struct {
	tx           *sql.Tx
	ctx          context.Context
	readOnly     bool
	directOutbox bool
	outboxToken  string
	outboxTasks  []outboxDirectTask
}

func (t *Tx) exec(q string, args ...any) sql.Result {
	r, e := t.tx.ExecContext(t.ctx, q, args...)
	must(e)
	return r
}

func (t *Tx) rows(q string, args ...any) []M {
	r, e := t.tx.QueryContext(t.ctx, q, args...)
	must(e)
	out, e := scanSQLRows(r)
	must(e)
	return out
}

func scanSQLRows(r *sql.Rows) ([]M, error) {
	defer r.Close()
	cols, e := r.Columns()
	if e != nil {
		return nil, e
	}
	out := []M{}
	for r.Next() {
		vals := make([]any, len(cols))
		ptr := make([]any, len(cols))
		for i := range vals {
			ptr[i] = &vals[i]
		}
		if e := r.Scan(ptr...); e != nil {
			return nil, e
		}
		m := M{}
		for i, k := range cols {
			v := vals[i]
			if b, ok := v.([]byte); ok {
				v = string(b)
			}
			m[k] = v
		}
		out = append(out, m)
	}
	if e := r.Err(); e != nil {
		return nil, e
	}
	return out, nil
}

func (t *Tx) one(q string, args ...any) M {
	r := t.rows(q, args...)
	if len(r) == 0 {
		return nil
	}
	return r[0]
}

func (t *Tx) count(q string, args ...any) int64 {
	var n int64
	must(t.tx.QueryRowContext(t.ctx, q, args...).Scan(&n))
	return n
}

func number(v any) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case float64:
		return int64(n)
	case json.Number:
		i, _ := n.Int64()
		return i
	case string:
		i, _ := strconv.ParseInt(n, 10, 64)
		return i
	case bool:
		if n {
			return 1
		}
	}
	return 0
}

func str(v any) string {
	if v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}

func flag(v any) bool { return number(v) != 0 }

func id() string {
	b := make([]byte, 16)
	_, e := rand.Read(b)
	must(e)
	return hex.EncodeToString(b)
}

func token() string {
	b := make([]byte, 32)
	_, e := rand.Read(b)
	must(e)
	return hex.EncodeToString(b)
}

func digest(s string) []byte {
	h := sha256.Sum256([]byte(s))
	return h[:]
}

func encoded(v any) string {
	b, e := json.Marshal(v)
	must(e)
	return string(b)
}

type Service struct {
	syncLookups  *syncLookupPool
	sendBatches  *messageBatcher
	directOutbox *outboxDirect
	kafka        *KafkaEvents
	DB           *sql.DB
	Redis        *redis.Client
	Config       Config
	Objects      *Objects
	Metrics      Metrics
	Log          *slog.Logger
}

// Open constructs the combined runtime used by integration tests and benchmarks.
func Open(c Config) (*Service, error) {
	if err := validateKafkaConfig(c); err != nil {
		return nil, err
	}
	if err := validateStorageConfig(c); err != nil {
		return nil, err
	}
	s, err := OpenBusiness(c)
	if err != nil {
		return nil, err
	}
	s.kafka = newKafkaEvents(c)
	s.Objects = NewObjects(c)
	return s, nil
}

func OpenBusiness(c Config) (*Service, error) {
	s, err := openDataService(c)
	if err != nil {
		return nil, err
	}
	if err := s.initOutboxDirect(); err != nil {
		s.Close()
		return nil, err
	}
	s.Redis = newRedisClient(c)
	if c.SyncLookupBatching {
		s.syncLookups = newSyncLookupPool(s.DB, s.Metrics)
	}
	if c.SendBatching {
		s.sendBatches = newMessageBatcher(s)
	}
	return s, nil
}

func OpenWorker(c Config) (*Service, error) {
	if err := validateKafkaConfig(c); err != nil {
		return nil, err
	}
	s, err := OpenCleanup(c)
	if err != nil {
		return nil, err
	}
	s.Redis = newRedisClient(c)
	s.kafka = newKafkaEvents(c)
	return s, nil
}

func OpenCleanup(c Config) (*Service, error) {
	if err := validateStorageConfig(c); err != nil {
		return nil, err
	}
	s, err := openDataService(c)
	if err != nil {
		return nil, err
	}
	s.Objects = NewObjects(c)
	return s, nil
}

func validateStorageConfig(c Config) error {
	if c.S3Key == "" || c.S3Secret == "" {
		return errors.New("S3 credentials are required")
	}
	return nil
}

func openDB(dsn string) (*sql.DB, error) {
	if dsn == "" {
		return nil, errors.New("MYSQL_DSN is required")
	}
	cfg, e := mysql.ParseDSN(dsn)
	if e != nil {
		return nil, e
	}
	cfg.ParseTime = true
	cfg.Loc = time.UTC
	cfg.MultiStatements = false
	// Single-statement authorized reads need a consistent read view even if
	// the server was configured with a weaker global isolation default.
	if cfg.Params == nil {
		cfg.Params = make(map[string]string)
	}
	cfg.Params["transaction_isolation"] = "'REPEATABLE-READ'"
	db, e := sql.Open("mysql", cfg.FormatDSN())
	if e != nil {
		return nil, e
	}
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(16)
	db.SetConnMaxLifetime(5 * time.Minute)
	return db, nil
}

func openDataService(c Config) (*Service, error) {
	db, err := openDB(c.DSN)
	if err != nil {
		return nil, err
	}
	s := &Service{DB: db, Config: c, Metrics: newMetrics(), Log: slog.New(slog.NewJSONHandler(os.Stdout, nil))}
	s.Metrics.Registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "im_outbox_pending", Help: "Pending outbox rows"}, func() float64 {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		var n float64
		if db.QueryRowContext(ctx, "SELECT COUNT(*) FROM outbox WHERE status='pending'").Scan(&n) != nil {
			return -1
		}
		return n
	}))
	s.registerQueueMetrics()
	return s, nil
}

func (s *Service) Close() {
	if s.sendBatches != nil {
		s.sendBatches.close()
	}
	if s.syncLookups != nil {
		s.syncLookups.close()
	}
	if s.directOutbox != nil {
		s.directOutbox.client.CloseIdleConnections()
	}
	if s.kafka != nil {
		_ = s.kafka.Close()
	}
	s.DB.Close()
	if s.Redis != nil {
		_ = s.Redis.Close()
	}
}

type txBeginner interface {
	BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error)
}

func runTx(ctx context.Context, db txBeginner, iso sql.IsolationLevel, fn func(*Tx) any) (result any, err error) {
	raw, e := db.BeginTx(ctx, &sql.TxOptions{Isolation: iso, ReadOnly: iso == sql.LevelRepeatableRead})
	if e != nil {
		return nil, e
	}
	defer raw.Rollback()
	defer func() {
		if p := recover(); p != nil {
			switch v := p.(type) {
			case *Fault:
				err = v
			case dbAbort:
				err = v.err
			default:
				panic(p)
			}
		}
	}()
	result = fn(&Tx{tx: raw, ctx: ctx, readOnly: iso == sql.LevelRepeatableRead})
	err = raw.Commit()
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (s *Service) transact(ctx context.Context, iso sql.IsolationLevel, fn func(*Tx) any) (any, error) {
	for attempt := 0; attempt < 5; attempt++ {
		var completed *Tx
		v, e := runTx(ctx, s.DB, iso, func(t *Tx) any {
			t.directOutbox = s.directOutbox != nil
			completed = t
			return fn(t)
		})
		var me *mysql.MySQLError
		if errors.As(e, &me) && (me.Number == 1213 || me.Number == 1205) {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Duration(5*(attempt+1)) * time.Millisecond):
			}
			continue
		}
		if errors.As(e, &me) && me.Number == 1062 {
			return nil, &Fault{Status: 409, Code: "conflict", Message: "resource already exists"}
		}
		if e == nil {
			s.enqueueOutbox(completed)
		}
		return v, e
	}
	return nil, &Fault{Status: 503, Code: "busy", Message: "transaction contention; retry"}
}

func (t *Tx) audit(actor int64, action, target string) {
	t.exec("INSERT INTO audit_events(actor_id,action,target) VALUES(?,?,?)", actor, action, target)
}

// Bound the number of recipient IDs in each set of SQL statements.
const sqlBatchRows = 512

func (t *Tx) emit(users []int64, kind string, data M) {
	sort.Slice(users, func(i, j int) bool { return users[i] < users[j] })
	ids, args := []int64{}, []any{}
	var last int64
	for _, u := range users {
		if u == last {
			continue
		}
		last = u
		ids, args = append(ids, u), append(args, u)
	}
	if len(ids) == 0 {
		return
	}
	if len(ids) > sqlBatchRows {
		for start := 0; start < len(ids); start += sqlBatchRows {
			t.emit(ids[start:min(start+sqlBatchRows, len(ids))], kind, data)
		}
		return
	}
	where := " WHERE id IN (" + strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",") + ")"
	update := "UPDATE users SET event_seq=event_seq+1"
	if kind == "conversation.changed" || kind == "group.changed" || kind == "message.created" {
		update += ",conversation_revision=conversation_revision+1"
	}
	affected, err := t.exec(update+where, args...).RowsAffected()
	must(err)
	if affected != int64(len(ids)) {
		must(sql.ErrNoRows)
	}
	// All selected user rows are locked until commit. Copy their newly assigned
	// sequence numbers on the server instead of serializing per-member rows.
	t.exec("INSERT INTO events(user_id,seq,kind,data) SELECT id,event_seq,?,? FROM users"+where,
		append([]any{kind, encoded(data)}, args...)...)
	if !t.directOutbox {
		t.exec("INSERT INTO outbox(user_id,event_seq) SELECT id,event_seq FROM users"+where+" ORDER BY id", args...)
		return
	}
	if t.outboxToken == "" {
		t.outboxToken = id()
	}
	t.exec(`INSERT INTO outbox(user_id,event_seq,status,attempts,lease_token,lease_until)
		SELECT id,event_seq,'processing',1,?,? FROM users`+where+" ORDER BY id",
		append([]any{t.outboxToken, time.Now().UTC().Add(taskLease)}, args...)...)
	for _, r := range t.rows("SELECT id,event_seq FROM users"+where+" ORDER BY id", args...) {
		t.outboxTasks = append(t.outboxTasks, outboxDirectTask{UserID: number(r["id"]), Cursor: number(r["event_seq"])})
	}
}

func (t *Tx) audience(cid int64) []int64 {
	rows := t.rows("SELECT user_id FROM members WHERE conversation_id=? AND active=1 ORDER BY user_id", cid)
	ids := []int64{}
	for _, r := range rows {
		ids = append(ids, number(r["user_id"]))
	}
	return ids
}

func limit(n int64) int64 {
	if n <= 0 {
		return 50
	}
	return min(n, 200)
}

func (s *Service) key(k string) string { return s.Config.Namespace + ":" + k }
