package im

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// The durable lease is created with the Outbox row, before the post-commit
// handoff. Pollers cannot claim it until expiration. Handoff is best effort:
// queue overflow, process death and HTTP failure all recover through MySQL.
const outboxDirectQueueSize = 64

// Finish a large fanout in fewer worker transactions. Keep poller claims
// smaller since those transactions acquire row locks before dispatch.
const outboxDirectBatchSize = 256

type outboxDirectTask struct {
	UserID int64 `json:"user_id"`
	Cursor int64 `json:"cursor"`
}

type outboxDirectBatch struct {
	Namespace string             `json:"namespace"`
	Token     string             `json:"lease_token"`
	Tasks     []outboxDirectTask `json:"tasks"`
}

type outboxDirect struct {
	queue  chan outboxDirectBatch
	client *http.Client
}

func (s *Service) initOutboxDirect() error {
	if s.Config.OutboxWorkerURL == "" {
		return nil
	}
	u, err := url.Parse(s.Config.OutboxWorkerURL)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return errors.New("OUTBOX_WORKER_URL must be an http(s) worker endpoint without credentials or query parameters")
	}
	if len(s.Config.GRPCSecret) < 32 {
		return errors.New("direct Outbox delivery requires GRPC_SERVICE_TOKEN of at least 32 bytes")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = max(1, s.Config.OutboxConcurrency)
	s.directOutbox = &outboxDirect{queue: make(chan outboxDirectBatch, outboxDirectQueueSize), client: &http.Client{
		Transport: transport, Timeout: 5 * time.Second,
		// Never forward the service credential to a redirected endpoint.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
	return nil
}

func (s *Service) enqueueOutbox(t *Tx) {
	if s.directOutbox == nil {
		return
	}
	for start := 0; start < len(t.outboxTasks); start += outboxDirectBatchSize {
		tasks := append([]outboxDirectTask(nil), t.outboxTasks[start:min(start+outboxDirectBatchSize, len(t.outboxTasks))]...)
		batch := outboxDirectBatch{Namespace: s.Config.Namespace, Token: t.outboxToken, Tasks: tasks}
		select {
		case s.directOutbox.queue <- batch:
			s.Metrics.OutboxDirectQueued.Add(float64(len(tasks)))
		default:
			// No goroutine per task, blocking send or unbounded in-memory backlog.
			s.Metrics.OutboxDirectFallback.Add(float64(len(tasks)))
		}
	}
}

func (s *Service) sendOutboxDirect(ctx context.Context, batch outboxDirectBatch) error {
	body, err := json.Marshal(batch)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.Config.OutboxWorkerURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+s.Config.GRPCSecret)
	req.Header.Set("Content-Type", "application/json")
	response, err := s.directOutbox.client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
	if response.StatusCode != http.StatusNoContent {
		return errors.New("worker rejected direct Outbox delivery")
	}
	return nil
}

func (s *Service) runOutboxDirect(ctx context.Context) {
	if s.directOutbox == nil {
		return
	}
	var wg sync.WaitGroup
	for i := 0; i < max(1, s.Config.OutboxConcurrency); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case batch := <-s.directOutbox.queue:
					if err := s.sendOutboxDirect(ctx, batch); err != nil {
						s.Metrics.OutboxDirectFallback.Add(float64(len(batch.Tasks)))
					}
				}
			}
		}()
	}
	wg.Wait()
}

// Only the worker's private HTTP listener installs this handler. Authentication,
// request size, batch size and concurrent requests are bounded before processing.
func (s *Service) WorkerHandler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", operationalHandler(s.Metrics, s.workerReady))
	slots := make(chan struct{}, max(1, s.Config.OutboxConcurrency))
	mux.HandleFunc("POST /internal/outbox", func(w http.ResponseWriter, r *http.Request) {
		if len(s.Config.GRPCSecret) < 32 || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+s.Config.GRPCSecret)) != 1 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		r.Body = http.MaxBytesReader(w, r.Body, 32<<10)
		defer r.Body.Close()
		decoder := json.NewDecoder(r.Body)
		decoder.DisallowUnknownFields()
		var batch outboxDirectBatch
		if err := decoder.Decode(&batch); err != nil || decoder.Decode(new(any)) != io.EOF || !s.validOutboxDirect(batch) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if err := s.publishOutboxDirect(ctx, batch); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}

func (s *Service) validOutboxDirect(b outboxDirectBatch) bool {
	if b.Namespace != s.Config.Namespace || len(b.Token) != 32 || len(b.Tasks) == 0 || len(b.Tasks) > outboxDirectBatchSize {
		return false
	}
	if _, err := hex.DecodeString(b.Token); err != nil {
		return false
	}
	for _, task := range b.Tasks {
		if task.UserID <= 0 || task.Cursor <= 0 {
			return false
		}
	}
	return true
}

// No SELECT or claim transaction on this path. A late/duplicate authenticated
// handoff can publish a duplicate hint, but cannot complete a reclaimed lease.
func (s *Service) publishOutboxDirect(ctx context.Context, b outboxDirectBatch) error {
	hints := make([]EventHint, len(b.Tasks))
	for i, task := range b.Tasks {
		hints[i] = EventHint{Namespace: b.Namespace, UserID: task.UserID, Cursor: task.Cursor}
	}
	err := s.publishOutboxHints(ctx, hints)
	set := "status='done',last_error=''"
	if err != nil {
		set = "status='pending',last_error='kafka_publish_failed',available_at=TIMESTAMPADD(SECOND,2,UTC_TIMESTAMP(6))"
	}
	args := []any{b.Token}
	for _, task := range b.Tasks {
		args = append(args, task.UserID, task.Cursor)
	}
	where := strings.TrimSuffix(strings.Repeat("(?,?),", len(b.Tasks)), ",")
	_, finishErr := s.DB.ExecContext(ctx, "UPDATE outbox SET "+set+",lease_token='',lease_until=NULL WHERE status='processing' AND lease_token=? AND attempts=1 AND (user_id,event_seq) IN ("+where+")", args...)
	return errors.Join(err, finishErr)
}
