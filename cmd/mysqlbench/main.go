// Isolated MySQL + Outbox + Kafka end-to-end load reproduction (no Raft).
// Requires the dedicated harbor_mysql_bench database and task-owned ports.
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"harbor-im/internal/client"
	"harbor-im/internal/im"
)

func must(e error) {
	if e != nil {
		panic(e)
	}
}

func token(n int) string {
	b := make([]byte, n)
	_, e := rand.Read(b)
	must(e)
	return hex.EncodeToString(b)
}

var outputMu sync.Mutex

func emit(v any) {
	outputMu.Lock()
	defer outputMu.Unlock()
	must(json.NewEncoder(os.Stdout).Encode(v))
}

var children []*exec.Cmd

func workDir() string {
	if dir := os.Getenv("MYSQL_BENCH_WORK_DIR"); dir != "" {
		return dir
	}
	return "/tmp/harbor-mysql-bench"
}

func start(mode, listen, group string, node int) *exec.Cmd {
	binary := os.Getenv("MYSQL_BENCH_SERVER_BINARY")
	if binary == "" {
		binary = filepath.Join(workDir(), "harbor")
	}
	c := exec.Command(binary, "-mode="+mode)
	c.Env = append(os.Environ(), "GRPC_BACKEND=127.0.0.1:38091", "WORKER_METRICS_ADDR=127.0.0.1:39090", "LISTEN_ADDR="+listen, "KAFKA_GROUP_ID="+group)
	if mode == "business" && os.Getenv("MYSQL_BENCH_OUTBOX_WORKER_URL") != "" {
		c.Env = append(c.Env, "OUTBOX_WORKER_URL="+os.Getenv("MYSQL_BENCH_OUTBOX_WORKER_URL"))
	}
	if node > 0 {
		c.Env = append(c.Env, "GRPC_ADDR=127.0.0.1:38091", "BUSINESS_METRICS_ADDR=127.0.0.1:39091")
	}
	f, e := os.Create(filepath.Join(workDir(), group+".log"))
	must(e)
	c.Stdout = f
	c.Stderr = f
	must(c.Start())
	f.Close()
	children = append(children, c)
	return c
}

func processSamples() map[string]any {
	out := map[string]any{}
	all := []int{os.Getpid()}
	for _, c := range children {
		all = append(all, c.Process.Pid)
	}
	for _, pid := range all {
		m := map[string]string{}
		for _, f := range []string{"stat", "status", "io"} {
			b, _ := os.ReadFile(fmt.Sprintf("/proc/%d/%s", pid, f))
			m[f] = string(b)
		}
		out[strconv.Itoa(pid)] = m
	}
	return out
}

func metric(port int, name string) float64 {
	c := http.Client{Timeout: 3 * time.Second}
	r, e := c.Get(fmt.Sprintf("http://127.0.0.1:%d/metrics", port))
	if e != nil {
		return -1
	}
	defer r.Body.Close()
	b, _ := io.ReadAll(r.Body)
	for _, l := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(l, name+" ") {
			f, _ := strconv.ParseFloat(strings.TrimPrefix(l, name+" "), 64)
			return f
		}
	}
	return -1
}

func status(db *sql.DB) map[string]float64 {
	rows, e := db.Query("SHOW GLOBAL STATUS WHERE Variable_name IN ('Questions','Queries','Threads_running','Threads_connected','Slow_queries','Com_select','Com_begin','Com_commit','Aborted_clients')")
	must(e)
	defer rows.Close()
	m := map[string]float64{}
	for rows.Next() {
		var k, v string
		must(rows.Scan(&k, &v))
		m[k], _ = strconv.ParseFloat(v, 64)
	}
	return m
}

type messageLocation struct {
	ConversationID int64 `json:"conversation_id"`
	Seq            int64 `json:"seq"`
}

type fetchedMessage struct {
	messageLocation
	ID          int64  `json:"id"`
	SenderID    int64  `json:"sender_id"`
	ClientMsgID string `json:"client_msg_id"`
	Text        string `json:"text"`
}

func decodeFetchedMessage(res *http.Response) (fetchedMessage, error) {
	var msg fetchedMessage
	raw, err := client.DecodeResponse(res)
	if err == nil {
		err = client.Decode(raw, "data", &msg, "id", "sender_id", "client_msg_id", "text", "conversation_id", "seq")
	}
	return msg, errors.Join(err, res.Body.Close())
}

type record struct {
	Stage, Sender                                        int
	Receiver                                             int
	ConversationID, Seq, MessageID, AckMessageID, AckSeq int64
	Start                                                time.Time
	Ack, Event, Body, Queue, HTTP                        float64
	Error                                                string
	Done                                                 bool
}

type observer struct {
	sync.Mutex
	records map[string]*record
}

func (o *observer) ack(key string, ok bool, reason string) {
	o.Lock()
	defer o.Unlock()
	if r := o.records[key]; r != nil {
		if ok {
			r.Ack = float64(time.Since(r.Start).Microseconds()) / 1000
		} else {
			r.Error = reason
		}
	}
}

func (o *observer) ackMessage(v client.Frame) {
	o.Lock()
	defer o.Unlock()
	r := o.records[v.RequestID]
	if r == nil {
		return
	}
	if err := v.AckError(); err != nil {
		r.Error = err.Error()
		return
	}
	ack, err := client.MessageACK(v.Data)
	if err != nil {
		r.Error = err.Error()
		return
	}
	r.AckMessageID = ack.MessageID
	r.AckSeq = ack.Seq
	if r.Done && (r.MessageID != r.AckMessageID || r.Seq != r.AckSeq) {
		r.Error = "ACK and event identity mismatch"
	}
	r.Ack = float64(time.Since(r.Start).Microseconds()) / 1000
}

func percentile(a []float64) map[string]any {
	if len(a) == 0 {
		return map[string]any{"samples": 0}
	}
	sort.Float64s(a)
	return map[string]any{"samples": len(a), "p50": a[len(a)/2], "p95": a[len(a)*95/100], "p99": a[len(a)*99/100], "max": a[len(a)-1]}
}

func (o *observer) report(stage int) map[string]any {
	o.Lock()
	defer o.Unlock()
	ack, event, body := []float64{}, []float64{}, []float64{}
	queue, request := []float64{}, []float64{}
	total, failed, missing, unknown := 0, 0, 0, 0
	first := ""
	for _, r := range o.records {
		if r.Stage != stage {
			continue
		}
		total++
		if r.Ack > 0 {
			ack = append(ack, r.Ack)
			if !r.Done {
				missing++
			}
		} else if r.Error == "" {
			unknown++
		}
		if r.Error != "" {
			failed++
			if first == "" {
				first = r.Error
			}
		}
		if r.Done {
			event = append(event, r.Event)
			body = append(body, r.Body)
			queue = append(queue, r.Queue)
			request = append(request, r.HTTP)
		}
	}
	return map[string]any{
		"submitted":                          total,
		"ack_success":                        len(ack),
		"explicit_errors":                    failed,
		"ack_unknown":                        unknown,
		"ack_success_without_recipient_body": missing,
		"recipient_bodies":                   len(body),
		"ack_ms":                             percentile(ack),
		"recipient_event_ms":                 percentile(event),
		"recipient_body_ms":                  percentile(body),
		"recipient_queue_ms":                 percentile(queue),
		"recipient_http_ms":                  percentile(request),
		"first_error":                        first,
	}
}

func main() {
	duration := flag.Int("seconds", 60, "offered load duration in seconds")
	warmup := flag.Int("warmup", 10, "settling time after connections open")
	recovery := flag.Int("recovery", 30, "post-load recovery observation seconds")
	bodyP95 := flag.Float64("max-body-p95-ms", 0, "fail if final recipient body p95 exceeds this diagnostic threshold; zero disables")
	groupCount := flag.Int("group-count", 0, "measure durable sends to one or four 500-member groups")
	flag.Parse()
	if *groupCount != 0 && *groupCount != 1 && *groupCount != 4 {
		panic("group-count must be 0, 1 or 4")
	}
	if *duration < 1 || *warmup < 0 || *recovery < 0 {
		panic("invalid benchmark duration")
	}
	cfg := im.LoadConfig()
	if !strings.Contains(cfg.DSN, "/harbor_mysql_bench?") {
		panic("requires isolated harbor_mysql_bench database")
	}
	s, e := im.Open(cfg)
	must(e)
	defer s.Close()
	must(s.Migrate(context.Background()))
	db := s.DB

	var database string
	must(db.QueryRow("SELECT DATABASE()").Scan(&database))
	if database != "harbor_mysql_bench" {
		panic("unsafe database")
	}
	conn, e := db.Conn(context.Background())
	must(e)
	_, e = conn.ExecContext(context.Background(), "SET FOREIGN_KEY_CHECKS=0")
	must(e)
	for _, table := range []string{
		"local_notifications",
		"push_jobs",
		"outbox",
		"events",
		"audit_events",
		"device_receipts",
		"message_deletions",
		"messages",
		"files",
		"group_requests",
		"members",
		"conversations",
		"blocks",
		"friend_requests",
		"friendships",
		"sessions",
		"users",
	} {
		_, e = conn.ExecContext(context.Background(), "TRUNCATE TABLE "+table)
		must(e)
	}
	_, e = conn.ExecContext(context.Background(), "SET FOREIGN_KEY_CHECKS=1")
	must(e)
	conn.Close()

	prefix := "wsm_" + token(5)
	tokens := make([]string, 5000)
	ids := make([]int64, 5000)
	tx, e := db.Begin()
	must(e)
	for i := range tokens {
		tokens[i] = token(32)
		h := sha256.Sum256([]byte(tokens[i]))
		rh := sha256.Sum256([]byte(token(32)))
		r, e := tx.Exec("INSERT INTO users(username,password_hash,display_name) VALUES(?,?,?)", fmt.Sprintf("%s_%d", prefix, i), "benchmark-no-login", prefix)
		must(e)
		ids[i], e = r.LastInsertId()
		must(e)
		_, e = tx.Exec("INSERT INTO sessions(id,user_id,device_id,device_name,access_hash,refresh_hash,access_expires,refresh_expires) VALUES(?,?,?,?,?,?,UTC_TIMESTAMP()+INTERVAL 1 HOUR,UTC_TIMESTAMP()+INTERVAL 1 DAY)", token(16), ids[i], "bench", "bench", h[:], rh[:])
		must(e)
	}
	must(tx.Commit())

	var cids []int64
	if *groupCount > 0 {
		cids = seedBenchGroups(db, ids, *groupCount)
	} else {
		// Pre-provision 2500 private conversations; all measured sends use the gateway.
		cids = make([]int64, 2500)
		tx, e = db.Begin()
		must(e)
		for i := range cids {
			a, b := ids[i*2], ids[i*2+1]
			_, e = tx.Exec("INSERT INTO friendships(user_id,peer_id) VALUES(?,?),(?,?)", a, b, b, a)
			must(e)
			r, e := tx.Exec("INSERT INTO conversations(kind,pair_key,owner_id) VALUES('direct',?,?)", fmt.Sprintf("%d:%d", a, b), a)
			must(e)
			cids[i], e = r.LastInsertId()
			must(e)
			_, e = tx.Exec("INSERT INTO members(conversation_id,user_id,role) VALUES(?,?,'member'),(?,?,'member')", cids[i], a, cids[i], b)
			must(e)
		}
		must(tx.Commit())
	}

	start("business", "", "business", 1)
	defer func() {
		for _, c := range children {
			_ = c.Process.Signal(os.Interrupt)
		}
		for _, c := range children {
			_ = c.Wait()
		}
	}()
	start("worker", "", "worker", 0)
	start("api", "127.0.0.1:38080", "gateway1", 0)
	start("api", "127.0.0.1:38081", "gateway2", 0)

	hc := http.Client{Timeout: 2 * time.Second}
	ready := false
	for i := 0; i < 60; i++ {
		r, e := hc.Get("http://127.0.0.1:38080/readyz")
		if e == nil {
			_ = r.Body.Close()
			if r.StatusCode == 200 {
				ready = true
				break
			}
		}
		time.Sleep(time.Second)
	}
	if !ready {
		panic("services not ready")
	}

	if *groupCount > 0 {
		runGroupWrites(db, cids, tokens)
		return
	}

	var active, failed, closed, events, fetchDropped, fetchErrors, duplicates atomic.Int64
	var stopping atomic.Bool
	conns := make([]*websocket.Conn, 5000)
	writeLocks := make([]sync.Mutex, 5000)
	errorsSeen := sync.Map{}
	obs := observer{records: map[string]*record{}}

	type fetchJob struct {
		user     int
		cid, seq int64
		arrived  time.Time
	}
	fetchQueue := make(chan fetchJob, 32768)
	fetchCtx, stopFetch := context.WithCancel(context.Background())
	defer stopFetch()
	transport := &http.Transport{MaxIdleConns: 512, MaxIdleConnsPerHost: 256, MaxConnsPerHost: 256}
	defer transport.CloseIdleConnections()
	fetchHTTP := &http.Client{Transport: transport, Timeout: 30 * time.Second}
	for worker := 0; worker < 256; worker++ {
		go func() {
			for {
				select {
				case <-fetchCtx.Done():
					return
				case job := <-fetchQueue:
					requestStarted := time.Now()
					req, err := http.NewRequestWithContext(fetchCtx, "GET", fmt.Sprintf("http://127.0.0.1:%d/v1/conversations/%d/messages/%d", 38080+job.user%2, job.cid, job.seq), nil)
					if err != nil {
						fetchErrors.Add(1)
						continue
					}
					req.Header.Set("Authorization", "Bearer "+tokens[job.user])
					res, err := fetchHTTP.Do(req)
					if err != nil {
						fetchErrors.Add(1)
						errorsSeen.Store(err.Error(), true)
						continue
					}
					message, err := decodeFetchedMessage(res)
					if err != nil {
						fetchErrors.Add(1)
						errorsSeen.Store(fmt.Sprintf("GET %s: %v", req.URL.Path, err), true)
						continue
					}
					if message.SenderID == ids[job.user] {
						continue
					}
					key := message.ClientMsgID
					at := time.Now()
					obs.Lock()
					if r := obs.records[key]; r != nil {
						if r.Sender^1 != job.user || message.SenderID != ids[r.Sender] || message.ConversationID != cids[r.Sender/2] || message.Text != "bench:"+key {
							r.Error = "wrong body, recipient or conversation"
						} else if r.Done {
							duplicates.Add(1)
						} else {
							r.Receiver = job.user
							r.ConversationID = job.cid
							r.Seq = message.Seq
							r.MessageID = message.ID
							if r.Ack > 0 && (r.AckMessageID != r.MessageID || r.AckSeq != r.Seq) {
								r.Error = "ACK and body identity mismatch"
							}
							r.Done = true
							r.Event = float64(job.arrived.Sub(r.Start).Microseconds()) / 1000
							r.Body = float64(at.Sub(r.Start).Microseconds()) / 1000
							r.Queue = float64(requestStarted.Sub(job.arrived).Microseconds()) / 1000
							r.HTTP = float64(at.Sub(requestStarted).Microseconds()) / 1000
						}
					} else {
						fetchErrors.Add(1)
					}
					obs.Unlock()
				}
			}
		}()
	}

	defer func() {
		stopping.Store(true)
		for _, c := range conns {
			if c != nil {
				_ = c.Close()
			}
		}
	}()
	sample := func() map[string]any {
		var backlog int
		must(db.QueryRow("SELECT COUNT(*) FROM outbox o JOIN users u ON o.user_id=u.id WHERE u.display_name=? AND o.status<>'done'", prefix).Scan(&backlog))
		return map[string]any{
			"processes":               processSamples(),
			"duplicates":              duplicates.Load(),
			"time":                    time.Now(),
			"active_client":           active.Load(),
			"failed_dials":            failed.Load(),
			"unexpected_closes":       closed.Load(),
			"gateway1_connections":    metric(38080, "im_ws_connections"),
			"gateway2_connections":    metric(38081, "im_ws_connections"),
			"rpc_total":               metric(39091, "im_rpc_requests_total"),
			"kafka_published":         metric(39090, "im_kafka_published_total"),
			"kafka_consumed_gateway1": metric(38080, "im_kafka_consumed_total"),
			"kafka_consumed_gateway2": metric(38081, "im_kafka_consumed_total"),
			"outbox_backlog":          backlog,
			"mysql":                   status(db),
			"sync_errors_gateway1":    metric(38080, "im_ws_sync_errors_total"),
			"sync_errors_gateway2":    metric(38081, "im_ws_sync_errors_total"),
			"fetch_errors":            fetchErrors.Load(),
			"fetch_dropped":           fetchDropped.Load(),
			"fetch_queue":             len(fetchQueue),
		}
	}
	emit(map[string]any{
		"scenario": "NO RAFT: 5000 online users, 2500 private pairs spanning two gateways, one MySQL business service, default Outbox 4 / push 8 workers, Kafka hints; both users fetch body over HTTP after WS event; no read/delivery receipts",
		"prefix":   prefix,
		"baseline": sample(),
	})
	ramp := time.Now()
	jobs := make(chan int)
	var wg sync.WaitGroup
	for j := 0; j < 8; j++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				local := net.ParseIP(fmt.Sprintf("127.3.%d.%d", i/250, i%250+1))
				nd := net.Dialer{Timeout: 10 * time.Second, LocalAddr: &net.TCPAddr{IP: local}}
				d := websocket.Dialer{NetDialContext: nd.DialContext, HandshakeTimeout: 15 * time.Second}
				c, response, e := d.Dial(fmt.Sprintf("ws://127.0.0.1:%d/v1/ws", 38080+i%2), nil)
				if e != nil && response != nil {
					e = errors.Join(fmt.Errorf("WS upgrade HTTP %d: %w", response.StatusCode, e), response.Body.Close())
				}
				if e == nil {
					e = c.SetReadDeadline(time.Now().Add(15 * time.Second))
				}
				if e == nil {
					e = c.WriteJSON(map[string]any{"v": 1, "op": "auth", "request_id": "auth", "access_token": tokens[i], "after": 0})
					if e == nil {
						var ack client.Frame
						ack, e = client.ReadFrame(c)
						if e == nil {
							e = ack.AuthError()
						}
					}
				}
				if e == nil {
					e = c.SetReadDeadline(time.Time{})
				}
				if e != nil {
					failed.Add(1)
					errorsSeen.Store(e.Error(), true)
					if c != nil {
						_ = c.Close()
					}
					continue
				}
				conns[i] = c
				active.Add(1)
				go func() {
					defer active.Add(-1)
					for {
						v, e := client.ReadFrame(c)
						if e != nil {
							if !stopping.Load() {
								closed.Add(1)
								errorsSeen.Store(e.Error(), true)
							}
							return
						}
						switch v.Type {
						case "ack", "error":
							obs.ackMessage(v)
							if v.Type == "error" {
								errorsSeen.Store(v.AckError().Error(), true)
							}
						case "event":
							events.Add(1)
							if v.Event.Kind != "message.created" {
								continue
							}
							var data messageLocation
							if err := client.Decode(v.Event.Data, "event.data", &data, "conversation_id", "seq"); err != nil {
								fetchErrors.Add(1)
								errorsSeen.Store(err.Error(), true)
								continue
							}
							job := fetchJob{user: i, cid: data.ConversationID, seq: data.Seq, arrived: time.Now()}
							select {
							case fetchQueue <- job:
							default:
								fetchDropped.Add(1)
							}
						}
					}
				}()
			}
		}()
	}
	for i := 0; i < 5000; i++ {
		jobs <- i
	}
	close(jobs)
	wg.Wait()

	emit(map[string]any{"connected": sample(), "ramp_seconds": time.Since(ramp).Seconds()})
	time.Sleep(time.Duration(*warmup) * time.Second)
	if active.Load() != 5000 {
		setupErrors := []string{}
		errorsSeen.Range(func(k, v any) bool {
			if len(setupErrors) < 10 {
				setupErrors = append(setupErrors, k.(string))
			}
			return true
		})
		emit(map[string]any{"setup_errors": setupErrors})
		panic("5000 connections were not established")
	}
	serial := 0
	var maxScheduleLag time.Duration
	for stage, rate := range []int{200} {
		before := status(db)
		rpcBefore := metric(39091, "im_rpc_requests_total")
		startTime := time.Now()
		emit(map[string]any{"stage_begin": stage, "target_messages_per_second": rate, "sample": sample()})
		seconds := *duration
		sem := make(chan struct{}, 128)
		var sendWG sync.WaitGroup
		dropped := 0

		sampleStop := make(chan struct{})
		var sampleWG sync.WaitGroup
		sampleWG.Add(1)
		go func() {
			defer sampleWG.Done()
			tick := time.NewTicker(10 * time.Second)
			defer tick.Stop()
			for {
				select {
				case <-sampleStop:
					return
				case <-tick.C:
					emit(map[string]any{"stage": stage, "target_messages_per_second": rate, "progress": obs.report(stage), "sample": sample()})
				}
			}
		}()
		for tick := 0; tick < seconds*100; tick++ {
			due := startTime.Add(time.Duration(tick) * 10 * time.Millisecond)
			time.Sleep(max(0, time.Until(due)))
			maxScheduleLag = max(maxScheduleLag, time.Since(due))
			n := ((tick+1)*rate)/100 - (tick*rate)/100
			for j := 0; j < n; j++ {
				serial++
				user := (serial - 1) % 5000
				key := fmt.Sprintf("s%d-m%d", stage, serial)
				select {
				case sem <- struct{}{}:
				default:
					dropped++
					continue
				}
				obs.Lock()
				obs.records[key] = &record{Stage: stage, Sender: user, Start: time.Now()}
				obs.Unlock()
				sendWG.Add(1)
				go func(user int, key string) {
					defer sendWG.Done()
					defer func() { <-sem }()
					writeLocks[user].Lock()
					defer writeLocks[user].Unlock()
					_ = conns[user].SetWriteDeadline(time.Now().Add(5 * time.Second))
					e := conns[user].WriteJSON(map[string]any{
						"v":          1,
						"op":         "message.send",
						"request_id": key,
						"data":       map[string]any{"conversation_id": cids[user/2], "client_msg_id": key, "kind": "text", "text": "bench:" + key},
					})
					if e != nil {
						obs.ack(key, false, e.Error())
					}
				}(user, key)
			}

		}
		sendWG.Wait()
		time.Sleep(max(0, time.Until(startTime.Add(time.Duration(seconds)*time.Second))))
		close(sampleStop)
		sampleWG.Wait()
		elapsed := time.Since(startTime).Seconds()
		after := status(db)
		rpcAfter := metric(39091, "im_rpc_requests_total")
		endSample := sample()
		rates := map[string]float64{}
		for k, v := range after {
			if k != "Threads_connected" && k != "Threads_running" {
				rates[k+"_per_second"] = (v - before[k]) / elapsed
			}
		}
		// Fixed bounded drain, counted separately from the offered-load interval.
		drain := time.Now()
		for time.Since(drain) < 20*time.Second {
			r := obs.report(stage)
			if r["ack_unknown"].(int) == 0 && r["ack_success_without_recipient_body"].(int) == 0 {
				break
			}
			time.Sleep(250 * time.Millisecond)
		}
		emit(map[string]any{
			"stage_result":               stage,
			"target_messages_per_second": rate,
			"seconds":                    elapsed,
			"generator_dropped":          dropped,
			"max_schedule_lag_ms":        float64(maxScheduleLag.Microseconds()) / 1000,
			"mysql_rates":                rates,
			"rpc_per_second":             (rpcAfter - rpcBefore) / elapsed,
			"end_of_load":                endSample,
			"drain_seconds":              time.Since(drain).Seconds(),
			"messages":                   obs.report(stage),
			"after_drain":                sample(),
		})
	}
	// Observe whether queued Outbox work drains after offered load ends.
	for i := 0; i < *recovery; i += 5 {
		emit(map[string]any{"recovery": i, "sample": sample()})
		time.Sleep(5 * time.Second)
	}
	for stage, rate := range []int{200} {
		emit(map[string]any{"final_stage": stage, "target_messages_per_second": rate, "messages": obs.report(stage)})
	}
	errs := []string{}
	errorsSeen.Range(func(k, v any) bool {
		if len(errs) < 10 {
			errs = append(errs, k.(string))
		}
		return true
	})
	finalSample := sample()
	finalSample["outbox_direct_queued"] = metric(39091, "im_outbox_direct_queued_total")
	finalSample["outbox_direct_fallback"] = metric(39091, "im_outbox_direct_fallback_total")
	emit(map[string]any{"final": finalSample, "errors": errs, "events": events.Load()})
	obs.Lock()
	raw := make(map[string]record, len(obs.records))
	for k, v := range obs.records {
		raw[k] = *v
	}
	obs.Unlock()
	evidenceDir := os.Getenv("MYSQL_BENCH_EVIDENCE_DIR")
	if evidenceDir == "" {
		evidenceDir = "docs/evidence-mysql-retest"
	}
	must(os.MkdirAll(evidenceDir, 0755))
	// Capture diagnostics after measurement so extra scrapes cannot change
	// offered load scheduling or any of the per-message latency samples.
	for _, target := range []struct {
		name string
		port int
	}{{"gateway1", 38080}, {"gateway2", 38081}, {"worker", 39090}, {"business", 39091}} {
		response, err := hc.Get(fmt.Sprintf("http://127.0.0.1:%d/metrics", target.port))
		must(err)
		metrics, err := io.ReadAll(response.Body)
		response.Body.Close()
		must(err)
		must(os.WriteFile(filepath.Join(evidenceDir, target.name+"-metrics.txt"), metrics, 0644))
	}
	f, e := os.Create(filepath.Join(evidenceDir, "messages.json"))
	must(e)
	must(json.NewEncoder(f).Encode(raw))
	f.Close()
	if *bodyP95 > 0 {
		result := obs.report(0)
		latency := result["recipient_body_ms"].(map[string]any)
		passed := result["recipient_bodies"].(int) == result["submitted"].(int) && result["explicit_errors"].(int) == 0 && result["ack_unknown"].(int) == 0
		if p95, ok := latency["p95"].(float64); !ok || p95 > *bodyP95 {
			passed = false
		}
		emit(map[string]any{"latency_check_passed": passed, "max_body_p95_ms": *bodyP95})
		if !passed {
			panic("recipient body latency exceeds diagnostic threshold or delivery incomplete")
		}
	}
}
