package im

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/segmentio/kafka-go"
)

func TestOutboxDirectOnlyEnqueuesCommittedEvents(t *testing.T) {
	for _, outcome := range []string{"commit", "rollback", "commit_failure"} {
		t.Run(outcome, func(t *testing.T) {
			db := &outboxTestDB{columns: []string{"id", "event_seq"}, rows: [][]driver.Value{{int64(7), int64(9)}}}
			if outcome == "commit_failure" {
				db.commitErr = errors.New("uncertain commit")
			}
			s := outboxTestService(t, db, func(context.Context, []kafka.Message) error {
				t.Fatal("transaction published directly to Kafka")
				return nil
			})
			s.Config.OutboxWorkerURL, s.Config.GRPCSecret = "http://worker/internal/outbox", strings.Repeat("s", 32)
			if err := s.initOutboxDirect(); err != nil {
				t.Fatal(err)
			}
			defer s.directOutbox.client.CloseIdleConnections()
			_, err := s.transact(context.Background(), sql.LevelReadCommitted, func(tx *Tx) any {
				tx.emit([]int64{7}, "message.created", M{"seq": 1})
				if len(s.directOutbox.queue) != 0 {
					t.Fatal("handoff before commit")
				}
				if outcome == "rollback" {
					must(errors.New("abort"))
				}
				return nil
			})
			if outcome != "commit" {
				if err == nil || len(s.directOutbox.queue) != 0 {
					t.Fatal("aborted transaction handed off a task", err)
				}
				return
			}
			if err != nil || len(s.directOutbox.queue) != 1 {
				t.Fatal("committed task not enqueued", err)
			}
			batch := <-s.directOutbox.queue
			if !s.validOutboxDirect(batch) || batch.Tasks[0] != (outboxDirectTask{UserID: 7, Cursor: 9}) {
				t.Fatal(batch)
			}
			insert := db.execs[len(db.execs)-1]
			if !strings.Contains(insert.query, "lease_token,lease_until") || !strings.Contains(insert.query, "event_seq,'processing',1") || insert.args[0].Value != batch.Token {
				t.Fatal("initial ownership was not persisted in the event transaction", insert)
			}
		})
	}
}

func TestOutboxDirectGroupHandoff(t *testing.T) {
	s := &Service{Metrics: newMetrics(), directOutbox: &outboxDirect{queue: make(chan outboxDirectBatch, outboxDirectQueueSize)}}
	tx := &Tx{outboxToken: id()}
	for u := int64(1); u <= 500; u++ {
		tx.outboxTasks = append(tx.outboxTasks, outboxDirectTask{UserID: u, Cursor: u + 1})
	}
	s.enqueueOutbox(tx)
	if len(s.directOutbox.queue) != 2 {
		t.Fatalf("500 recipients produced %d batches", len(s.directOutbox.queue))
	}
	var received []outboxDirectTask
	for len(s.directOutbox.queue) > 0 {
		batch := <-s.directOutbox.queue
		if batch.Token != tx.outboxToken || !s.validOutboxDirect(batch) {
			t.Fatal("worker cannot accept the committed batch")
		}
		received = append(received, batch.Tasks...)
	}
	if !slices.Equal(received, tx.outboxTasks) {
		t.Fatal("handoff changed recipient or event sequence")
	}
}

func TestOutboxDirectQueueIsBoundedAndFallsBack(t *testing.T) {
	s := outboxTestService(t, &outboxTestDB{}, func(context.Context, []kafka.Message) error { return nil })
	s.Config.OutboxWorkerURL, s.Config.GRPCSecret = "http://worker/internal/outbox", strings.Repeat("s", 32)
	if err := s.initOutboxDirect(); err != nil {
		t.Fatal(err)
	}
	defer s.directOutbox.client.CloseIdleConnections()
	tasks := make([]outboxDirectTask, outboxDirectBatchSize+1)
	for i := range tasks {
		tasks[i] = outboxDirectTask{UserID: int64(i + 1), Cursor: 1}
	}
	tx := &Tx{outboxToken: id(), outboxTasks: tasks}
	for i := 0; i < outboxDirectQueueSize; i++ {
		s.directOutbox.queue <- outboxDirectBatch{}
	}
	s.enqueueOutbox(tx)
	if len(s.directOutbox.queue) != outboxDirectQueueSize || outboxCounter(t, s.Metrics.OutboxDirectFallback) != float64(len(tasks)) {
		t.Fatal("overflow did not stay bounded and fall back")
	}
}

func TestOutboxDirectWorkerValidatesAndPublishesWithoutSelect(t *testing.T) {
	for _, outcome := range []string{
		"success",
		"kafka_failure",
		"finish_failure",
		"unauthorized",
		"wrong_namespace",
		"oversized",
		"invalid_token",
		"trailing_json",
	} {
		t.Run(outcome, func(t *testing.T) {
			db := &outboxTestDB{}
			if outcome == "finish_failure" {
				db.finishErr = errors.New("completion unavailable")
			}
			calls := 0
			s := outboxTestService(t, db, func(_ context.Context, messages []kafka.Message) error {
				calls++
				var hint EventHint
				if len(messages) != 1 || json.Unmarshal(messages[0].Value, &hint) != nil || hint.UserID != 7 || hint.Cursor != 9 {
					t.Fatal("changed notification identity")
				}
				if outcome == "kafka_failure" {
					return errors.New("Kafka unavailable")
				}
				return nil
			})
			s.Config.GRPCSecret = strings.Repeat("s", 32)
			batch := outboxDirectBatch{Namespace: s.Config.Namespace, Token: id(), Tasks: []outboxDirectTask{{UserID: 7, Cursor: 9}}}
			if outcome == "wrong_namespace" {
				batch.Namespace = "another-env"
			}
			if outcome == "oversized" {
				batch.Tasks = make([]outboxDirectTask, outboxDirectBatchSize+1)
			}
			if outcome == "invalid_token" {
				batch.Token = "invalid"
			}
			body, _ := json.Marshal(batch)
			if outcome == "trailing_json" {
				body = append(body, []byte(" {}")...)
			}
			req := httptest.NewRequest(http.MethodPost, "/internal/outbox", bytes.NewReader(body))
			req.Header.Set("Authorization", "Bearer "+s.Config.GRPCSecret)
			if outcome == "unauthorized" {
				req.Header.Del("Authorization")
			}
			rec := httptest.NewRecorder()
			s.WorkerHandler().ServeHTTP(rec, req)
			want := http.StatusBadRequest
			switch outcome {
			case "success":
				want = http.StatusNoContent
			case "kafka_failure", "finish_failure":
				want = http.StatusServiceUnavailable
			case "unauthorized":
				want = http.StatusUnauthorized
			}
			if rec.Code != want || len(db.queries) != 0 {
				t.Fatal("unexpected response or SELECT", rec.Code, db.queries)
			}
			if want == http.StatusNoContent || want == http.StatusServiceUnavailable {
				if calls != 1 || len(db.execs) != 1 {
					t.Fatal("expected one publication and one completion UPDATE", calls, db.execs)
				}
				finish := db.execs[0]
				if !strings.Contains(finish.query, "status='processing' AND lease_token=? AND attempts=1") || finish.args[0].Value != batch.Token {
					t.Fatal("unfenced completion", finish)
				}
				if outcome == "kafka_failure" && !strings.Contains(finish.query, "status='pending'") {
					t.Fatal("failed publish was not retried")
				}
			} else if calls != 0 || len(db.execs) != 0 {
				t.Fatal("invalid request reached Kafka/database")
			}
		})
	}
}
