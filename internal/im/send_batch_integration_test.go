package im

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

// Use a disposable MySQL schema. No Redis, Kafka, or development database is
// accessed: the full business SendMessage transaction is the measured boundary.
func sendBatchTestDB(t *testing.T, flag string) (*sql.DB, *pushSQLCounts) {
	t.Helper()
	if os.Getenv(flag) != "1" {
		t.Skip("set " + flag + "=1 and SEND_BATCH_TEST_DSN to a disposable harbor_send_batch_test database")
	}
	cfg, err := mysql.ParseDSN(os.Getenv("SEND_BATCH_TEST_DSN"))
	if err != nil || cfg.DBName != "harbor_send_batch_test" {
		t.Fatal("requires isolated harbor_send_batch_test database", err)
	}
	cfg.ParseTime, cfg.InterpolateParams = true, true
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}
	counts := &pushSQLCounts{}
	db := sql.OpenDB(pushCountConnector{Connector: connector, counts: counts})
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(16)
	t.Cleanup(func() { db.Close() })
	if err = migrateDatabase(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	return db, counts
}

func resetSendBatchFixtures(t *testing.T, db *sql.DB, members int) []string {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var schema string
	if err = conn.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&schema); err != nil || schema != "harbor_send_batch_test" {
		t.Fatal("unsafe test schema", schema, err)
	}
	if _, err = conn.ExecContext(ctx, "SET FOREIGN_KEY_CHECKS=0"); err != nil {
		t.Fatal(err)
	}
	defer conn.ExecContext(ctx, "SET FOREIGN_KEY_CHECKS=1")
	for _, table := range []string{"local_notifications", "push_jobs", "outbox", "events", "audit_events", "device_receipts", "message_deletions", "messages", "files", "group_requests", "members", "conversations", "blocks", "friend_requests", "friendships", "sessions", "users"} {
		if _, err = conn.ExecContext(ctx, "TRUNCATE TABLE "+table); err != nil {
			t.Fatal(err)
		}
	}
	tokens := make([]string, members+1) // last user is an outsider
	var users, sessions, memberships []string
	var userArgs, sessionArgs, memberArgs []any
	for i := range tokens {
		uid := i + 1
		tokens[i] = fmt.Sprintf("%064d", uid)
		users = append(users, "(?,?,?,?)")
		userArgs = append(userArgs, uid, fmt.Sprintf("batch%d", uid), "unused", "Batch user")
		sessions = append(sessions, "(?,?,?,?,?,?,UTC_TIMESTAMP(6)+INTERVAL 1 DAY,UTC_TIMESTAMP(6)+INTERVAL 1 DAY)")
		sessionArgs = append(sessionArgs, fmt.Sprintf("%032d", uid), uid, "device", "bench", digest(tokens[i]), digest("refresh"+tokens[i]))
		if i < members {
			memberships = append(memberships, "(1,?,?)")
			role := "member"
			if i == 0 {
				role = "owner"
			}
			memberArgs = append(memberArgs, uid, role)
		}
	}
	pushExec(t, db, "INSERT INTO users(id,username,password_hash,display_name) VALUES"+strings.Join(users, ","), userArgs...)
	pushExec(t, db, "INSERT INTO sessions(id,user_id,device_id,device_name,access_hash,refresh_hash,access_expires,refresh_expires) VALUES"+strings.Join(sessions, ","), sessionArgs...)
	pushExec(t, db, "INSERT INTO conversations(id,kind,owner_id) VALUES(1,'group',1)")
	pushExec(t, db, "INSERT INTO members(conversation_id,user_id,role) VALUES"+strings.Join(memberships, ","), memberArgs...)
	return tokens
}

func batchRequest(token, id, body string) messageSendRequest {
	return messageSendRequest{ctx: context.Background(), access: token, command: SendMessageCommand{ConversationID: 1, ClientMsgID: id, Kind: "text", Text: body}}
}

func assertBatchACK(t *testing.T, result messageSendResult, seq int64, duplicate bool) int64 {
	t.Helper()
	if result.err != nil {
		t.Fatal(result.err)
	}
	ack := result.value.(M)
	if number(ack["seq"]) != seq || flag(ack["duplicate"]) != duplicate || number(ack["message_id"]) <= 0 || str(ack["status"]) != "server_received" {
		t.Fatalf("unexpected ACK: %#v expected seq=%d duplicate=%v", ack, seq, duplicate)
	}
	return number(ack["message_id"])
}

func assertBatchFault(t *testing.T, result messageSendResult, code string) {
	t.Helper()
	var fault *Fault
	if !errors.As(result.err, &fault) || fault.Code != code || result.value != nil {
		t.Fatalf("expected %s, got %+v", code, result)
	}
}

func assertBatchCounts(t *testing.T, db *sql.DB, messages, members int64) {
	t.Helper()
	for query, want := range map[string]int64{
		"SELECT seq FROM conversations WHERE id=1":                                 messages,
		"SELECT COUNT(*) FROM messages":                                            messages,
		"SELECT COUNT(*) FROM events WHERE kind='message.created'":                 messages * members,
		"SELECT COUNT(*) FROM outbox":                                              messages * members,
		"SELECT COUNT(*) FROM messages WHERE seq<1 OR seq>" + fmt.Sprint(messages): 0,
		"SELECT COUNT(*) FROM users u JOIN members m ON u.id=m.user_id WHERE u.event_seq<>" + fmt.Sprint(messages) + " OR u.conversation_revision<>" + fmt.Sprint(messages): 0,
		"SELECT COUNT(*) FROM events WHERE seq<>CAST(JSON_UNQUOTE(JSON_EXTRACT(data,'$.seq')) AS UNSIGNED)":                                                                 0,
		"SELECT COUNT(*) FROM outbox o LEFT JOIN events e ON e.user_id=o.user_id AND e.seq=o.event_seq WHERE e.seq IS NULL":                                                 0,
	} {
		var got int64
		if err := db.QueryRow(query).Scan(&got); err != nil || got != want {
			t.Fatalf("%s: got %d want %d; %v", query, got, want, err)
		}
	}
}

func TestSendMessageBatchIntegration(t *testing.T) {
	db, _ := sendBatchTestDB(t, "HARBOR_SEND_BATCH_TEST")
	tokens := resetSendBatchFixtures(t, db, 3)
	s := &Service{DB: db, Metrics: newMetrics(), directOutbox: &outboxDirect{queue: make(chan outboxDirectBatch, 64)}}
	ctx := context.Background()
	pushExec(t, db, "UPDATE members SET hidden=1 WHERE user_id=3")
	pushExec(t, db, "UPDATE sessions SET push_token='test' WHERE user_id<=3")
	first := batchRequest(tokens[0], "first", "hello")
	first.command.Mentions = []int64{3, 2, 3}
	duplicate := batchRequest(tokens[0], "first", "hello")
	duplicate.command.Mentions = []int64{2, 3}
	conflict := duplicate
	conflict.command.Text = "changed"
	reply := batchRequest(tokens[1], "reply", "reply to first")
	reply.command.ReplySeq = 1
	badReply := batchRequest(tokens[1], "bad-reply", "guess")
	badReply.command.ReplySeq = 99
	batch := []messageSendRequest{first, duplicate, conflict, batchRequest(tokens[3], "outsider", "forbidden"), batchRequest("bad-token", "unauthorized", "no"), reply, badReply, batchRequest(tokens[2], "first", "last")}
	results := s.sendMessageBatch(ctx, batch)
	mid := assertBatchACK(t, results[0], 1, false)
	if assertBatchACK(t, results[1], 1, true) != mid {
		t.Fatal("duplicate ACK changed message ID")
	}
	assertBatchFault(t, results[2], "idempotency_conflict")
	assertBatchFault(t, results[3], "forbidden")
	assertBatchFault(t, results[4], "unauthorized")
	assertBatchACK(t, results[5], 2, false)
	assertBatchFault(t, results[6], "invalid_reply")
	assertBatchACK(t, results[7], 3, false)
	assertBatchCounts(t, db, 3, 3)
	var jobs, hidden int
	if err := db.QueryRow("SELECT COUNT(*) FROM push_jobs j JOIN sessions s ON s.id=j.session_id JOIN messages m ON m.conversation_id=j.conversation_id AND m.seq=j.message_seq WHERE s.user_id<>m.sender_id").Scan(&jobs); err != nil || jobs != 6 {
		t.Fatal("push fanout", jobs, err)
	}
	if err := db.QueryRow("SELECT COUNT(*) FROM members WHERE hidden=1").Scan(&hidden); err != nil || hidden != 0 {
		t.Fatal("hidden members", hidden, err)
	}
	select {
	case handoff := <-s.directOutbox.queue:
		if len(handoff.Tasks) != 9 || handoff.Token == "" {
			t.Fatal("missing direct outbox tasks", handoff)
		}
		for i, task := range handoff.Tasks {
			if task.UserID != int64(i/3+1) || task.Cursor != int64(i%3+1) {
				t.Fatal("unordered direct outbox task", task)
			}
		}
	default:
		t.Fatal("missing post-commit outbox handoff")
	}
	retry := s.sendMessageBatch(ctx, []messageSendRequest{duplicate, batchRequest(tokens[1], "fourth", "fourth")})
	if assertBatchACK(t, retry[0], 1, true) != mid {
		t.Fatal("cross-batch duplicate changed message ID")
	}
	assertBatchACK(t, retry[1], 4, false)
	assertBatchCounts(t, db, 4, 3)
	// Force an SQL error only after the bulk messages and conversation sequence
	// have been written. Every staged row and event must roll back together.
	pushExec(t, db, "UPDATE users SET event_seq=? WHERE id=2", int64(math.MaxInt64-1))
	fifth := batchRequest(tokens[0], "fifth", "five")
	sixth := batchRequest(tokens[1], "sixth", "six")
	handoffsBefore := len(s.directOutbox.queue)
	for _, result := range s.sendMessageBatch(ctx, []messageSendRequest{fifth, sixth}) {
		if result.err == nil || result.value != nil {
			t.Fatal("ACK escaped failed transaction", result)
		}
	}
	if len(s.directOutbox.queue) != handoffsBefore {
		t.Fatal("rolled-back transaction dispatched an outbox handoff")
	}
	pushExec(t, db, "UPDATE users SET event_seq=4 WHERE id=2")
	assertBatchCounts(t, db, 4, 3)
	results = s.sendMessageBatch(ctx, []messageSendRequest{fifth, sixth})
	assertBatchACK(t, results[0], 5, false)
	assertBatchACK(t, results[1], 6, false)
	assertBatchCounts(t, db, 6, 3)
	// Exercise the public entry point and two independent batching instances.
	s.sendBatches = newMessageBatcher(s)
	defer s.sendBatches.close()
	other := &Service{DB: db, Metrics: newMetrics()}
	other.sendBatches = newMessageBatcher(other)
	defer other.sendBatches.close()
	const n = 24
	var wg sync.WaitGroup
	responses := make([]messageSendResult, n)
	start := make(chan struct{})
	for i := range responses {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			service := s
			if i%2 == 0 {
				service = other
			}
			request := batchRequest(tokens[0], "concurrent-duplicate", "same")
			if i >= 12 {
				request = batchRequest(tokens[i%3], fmt.Sprintf("unique-%d", i), "distinct")
			}
			v, e := service.SendMessage(ctx, request.access, request.command)
			responses[i] = messageSendResult{v, e}
		}()
	}
	close(start)
	wg.Wait()
	var duplicateID, duplicateSeq int64
	seqs := map[int64]bool{}
	newDuplicates := 0
	for i, r := range responses {
		if r.err != nil {
			t.Fatal(i, r.err)
		}
		ack := r.value.(M)
		seq := number(ack["seq"])
		if i < 12 {
			if duplicateID == 0 {
				duplicateID = number(ack["message_id"])
				duplicateSeq = seq
			}
			if duplicateID != number(ack["message_id"]) || duplicateSeq != seq {
				t.Fatal("duplicate returned inconsistent identity", ack)
			}
			if !flag(ack["duplicate"]) {
				newDuplicates++
			}
		} else {
			if seqs[seq] || flag(ack["duplicate"]) {
				t.Fatal("distinct send duplicated", ack)
			}
			seqs[seq] = true
		}
	}
	if newDuplicates != 1 || seqs[duplicateSeq] {
		t.Fatal("incorrect concurrent deduplication", newDuplicates, duplicateSeq, seqs)
	}
	assertBatchCounts(t, db, 19, 3)
	// Check the public history and incremental sync APIs as well as raw rows.
	for _, token := range tokens[:3] {
		var cursor int64
		for cursor < 19 {
			page, err := s.SyncEvents(ctx, token, SyncEventsCommand{After: cursor, Limit: 4})
			if err != nil {
				t.Fatal(err)
			}
			events := page.(M)["events"].([]M)
			if len(events) == 0 {
				t.Fatal("missing sync events", cursor)
			}
			for _, event := range events {
				cursor++
				if number(event["seq"]) != cursor || number(event["data"].(M)["seq"]) != cursor {
					t.Fatal("sync event order mismatch", cursor, event)
				}
			}
			if number(page.(M)["next_cursor"]) != cursor {
				t.Fatal("incorrect next cursor", page)
			}
		}
	}
	history, err := s.ListMessages(ctx, tokens[0], ListMessagesCommand{ConversationID: 1, Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	rows := history.([]M)
	if len(rows) != 19 {
		t.Fatal("incorrect history size", len(rows))
	}
	for i, row := range rows {
		if number(row["seq"]) != int64(19-i) {
			t.Fatal("history order mismatch", row)
		}
	}
	// The old one-message implementation must still recognize batch inserts.
	v, e := other.sendMessageSingle(ctx, tokens[0], duplicate.command)
	if assertBatchACK(t, messageSendResult{v, e}, 1, true) != mid {
		t.Fatal("single-message retry changed batch message ID")
	}
	v, e = other.sendMessageSingle(ctx, tokens[0], batchRequest(tokens[0], "first", "hello").command)
	assertBatchFault(t, messageSendResult{v, e}, "idempotency_conflict")
	// The batching switch also covers direct conversations and attachments.
	pushExec(t, db, "INSERT INTO conversations(id,kind,owner_id,pair_key) VALUES(2,'direct',1,'1:2')")
	pushExec(t, db, "INSERT INTO members(conversation_id,user_id,role) VALUES(2,1,'member'),(2,2,'member')")
	pushExec(t, db, "INSERT INTO friendships(user_id,peer_id) VALUES(1,2),(2,1)")
	fileID := strings.Repeat("f", 32)
	pushExec(t, db, "INSERT INTO files(id,owner_id,name,mime,size,object_key,status) VALUES(?,2,'image.png','image/png',10,?,'ready')", fileID, fileID)
	private := batchRequest(tokens[0], "first", "same ID in a new conversation")
	private.command.ConversationID = 2
	attachment := batchRequest(tokens[1], "attachment", "image reply")
	attachment.command.ConversationID, attachment.command.Kind, attachment.command.FileID, attachment.command.ReplySeq = 2, "image", fileID, 1
	results = s.sendMessageBatch(ctx, []messageSendRequest{private, attachment})
	privateID := assertBatchACK(t, results[0], 1, false)
	assertBatchACK(t, results[1], 2, false)
	if privateID == mid {
		t.Fatal("message identity reused across conversations")
	}
	pushExec(t, db, "INSERT INTO blocks(user_id,peer_id) VALUES(2,1)")
	blocked := private
	blocked.command.ClientMsgID = "blocked"
	results = s.sendMessageBatch(ctx, []messageSendRequest{private, blocked})
	if assertBatchACK(t, results[0], 1, true) != privateID {
		t.Fatal("blocked duplicate lost original ACK")
	}
	assertBatchFault(t, results[1], "forbidden")
}

func TestSendMessageBatchPerformance(t *testing.T) {
	db, counts := sendBatchTestDB(t, "HARBOR_SEND_BATCH_BENCH")
	const messages = 200
	const members = 500
	const burst = 8
	lockWait := func() int64 {
		t.Helper()
		var name string
		var ms int64
		if err := db.QueryRow("SHOW GLOBAL STATUS LIKE 'Innodb_row_lock_time'").Scan(&name, &ms); err != nil {
			t.Fatal(err)
		}
		return ms
	}
	// Alternating baseline and batch rounds (warm-up first), same real DB,
	// fixture, connection pool and durable ACK boundary. Closed-loop bursts.
	for round := 0; round < 4; round++ {
		for _, batched := range []bool{round%2 == 1, round%2 == 0} {
			tokens := resetSendBatchFixtures(t, db, members)
			s := &Service{DB: db, Metrics: newMetrics(), directOutbox: &outboxDirect{queue: make(chan outboxDirectBatch, 64)}}
			if batched {
				s.sendBatches = newMessageBatcher(s)
			}
			beforeLockWait := lockWait()
			counts.transactions.Store(0)
			counts.queries.Store(0)
			counts.execs.Store(0)
			latencies := make([]float64, messages)
			started := time.Now()
			for offset := 0; offset < messages; offset += burst {
				var wg sync.WaitGroup
				start := make(chan struct{})
				errs := make([]error, burst)
				for j := range burst {
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-start
						i := offset + j
						begin := time.Now()
						r := batchRequest(tokens[i], fmt.Sprintf("bench-%d", i), "hello")
						v, err := s.SendMessage(context.Background(), r.access, r.command)
						if err == nil {
							ack := v.(M)
							if flag(ack["duplicate"]) || number(ack["message_id"]) <= 0 {
								err = fmt.Errorf("bad ACK: %v", ack)
							}
						}
						errs[j] = err
						latencies[i] = float64(time.Since(begin).Microseconds()) / 1000
					}()
				}
				close(start)
				wg.Wait()
				for _, err := range errs {
					if err != nil {
						t.Fatal(err)
					}
				}
				// Leave durable rows intact; simulate dequeue only, outside ACK timing.
				for len(s.directOutbox.queue) > 0 {
					<-s.directOutbox.queue
				}
			}
			elapsed := time.Since(started)
			if s.sendBatches != nil {
				s.sendBatches.close()
			}
			transactions, queries, execs := counts.transactions.Load(), counts.queries.Load(), counts.execs.Load()
			lockWaitMS := lockWait() - beforeLockWait
			sort.Float64s(latencies)
			percentile := func(p float64) float64 { return latencies[int(math.Ceil(p*float64(len(latencies))))-1] }
			result := M{"round": round, "batch": batched, "messages": messages, "members": members, "burst": burst, "seconds": elapsed.Seconds(), "throughput": float64(messages) / elapsed.Seconds(), "ack_p50_ms": percentile(.5), "ack_p95_ms": percentile(.95), "ack_p99_ms": percentile(.99), "transactions": transactions, "queries": queries, "execs": execs, "mysql_row_lock_wait_ms": lockWaitMS}
			assertBatchCounts(t, db, messages, members)
			data, _ := json.Marshal(result)
			t.Logf("SEND_BATCH_BENCH %s", data)
		}
	}
}
