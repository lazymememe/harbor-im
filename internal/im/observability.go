package im

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"harbor-im/migrations"
)

type Metrics struct {
	SyncLookupBatches, SyncLookupTasks                      prometheus.Counter
	KafkaLag                                                prometheus.Histogram
	OutboxDirectQueued, OutboxDirectFallback                prometheus.Counter
	KafkaPublished, KafkaConsumed, KafkaErrors, RPCRequests prometheus.Counter
	Connections                                             prometheus.Gauge
	Slow, Failures                                          prometheus.Counter
	SyncErrors                                              prometheus.Counter
	Latency                                                 prometheus.Histogram
	SyncLatency, EventAge, WriteQueueLatency                prometheus.Histogram
	Registry                                                *prometheus.Registry
}

// Classify without logging query strings, credentials, tokens or message bodies.
func errorClass(err error) string {
	var fault *Fault
	if errors.As(err, &fault) {
		return fault.Code
	}
	var db *mysql.MySQLError
	if errors.As(err, &db) {
		return fmt.Sprintf("mysql_%d", db.Number)
	}
	if errors.Is(err, context.Canceled) {
		return "cancelled"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	var network net.Error
	if errors.As(err, &network) {
		return "network_error"
	}
	return "internal_error"
}

func (s *Service) registerQueueMetrics() {
	for _, queue := range []QueueKind{OutboxQueue, PushQueue} {
		specs := []struct{ name, help, query string }{
			{
				"im_queue_failed",
				"Failed tasks requiring operator attention",
				"SELECT COUNT(*) FROM " + queue.table() + " WHERE status='failed'",
			},
			{
				"im_queue_processing",
				"Leased tasks currently in progress",
				"SELECT COUNT(*) FROM " + queue.table() + " WHERE status='processing'",
			},
			{
				"im_queue_overdue_seconds",
				"Age of oldest due pending task, excluding retry delays",
				"SELECT COALESCE(GREATEST(TIMESTAMPDIFF(MICROSECOND,MIN(available_at),UTC_TIMESTAMP(6))/1000000,0),0) FROM " + queue.table() + " WHERE status='pending' AND available_at<=UTC_TIMESTAMP(6)",
			},
		}
		for _, spec := range specs {
			s.Metrics.Registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: spec.name, Help: spec.help, ConstLabels: prometheus.Labels{"queue": string(queue)}}, func() float64 {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				var value float64
				if err := s.DB.QueryRowContext(ctx, spec.query).Scan(&value); err != nil {
					return -1
				}
				return value
			}))
		}
	}
}

func newMetrics() Metrics {
	reg := prometheus.NewRegistry()
	m := Metrics{
		SyncLookupBatches: prometheus.NewCounter(prometheus.CounterOpts{Name: "im_sync_lookup_batches_total", Help: "Batched live session and event cursor queries"}),
		SyncLookupTasks:   prometheus.NewCounter(prometheus.CounterOpts{Name: "im_sync_lookup_tasks_total", Help: "Requests included in batched live session queries"}),
		KafkaLag: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "im_kafka_hint_age_seconds",
			Help:    "Kafka record creation to gateway dispatch; requires synchronized clocks",
			Buckets: prometheus.DefBuckets,
		}),
		OutboxDirectQueued:   prometheus.NewCounter(prometheus.CounterOpts{Name: "im_outbox_direct_queued_total", Help: "Committed Outbox tasks queued for direct handoff"}),
		OutboxDirectFallback: prometheus.NewCounter(prometheus.CounterOpts{Name: "im_outbox_direct_fallback_total", Help: "Direct Outbox handoffs left for lease-expiry recovery"}),
		Connections:          prometheus.NewGauge(prometheus.GaugeOpts{Name: "im_ws_connections", Help: "Active local WebSocket connections"}),
		Slow:                 prometheus.NewCounter(prometheus.CounterOpts{Name: "im_slow_disconnects_total", Help: "Backpressure disconnects"}),
		Failures:             prometheus.NewCounter(prometheus.CounterOpts{Name: "im_delivery_failures_total", Help: "Outbox or push failures"}),
		Latency:              prometheus.NewHistogram(prometheus.HistogramOpts{Name: "im_message_seconds", Help: "Message transaction latency", Buckets: prometheus.DefBuckets}),
		SyncLatency:          prometheus.NewHistogram(prometheus.HistogramOpts{Name: "im_ws_sync_seconds", Help: "Gateway event synchronization RPC latency", Buckets: prometheus.DefBuckets}),
		EventAge: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "im_ws_event_age_seconds",
			Help:    "Event creation to gateway enqueue; requires synchronized service clocks",
			Buckets: prometheus.DefBuckets,
		}),
		WriteQueueLatency: prometheus.NewHistogram(prometheus.HistogramOpts{Name: "im_ws_write_queue_seconds", Help: "WebSocket frame enqueue to start of write", Buckets: prometheus.DefBuckets}),
		KafkaPublished:    prometheus.NewCounter(prometheus.CounterOpts{Name: "im_kafka_published_total", Help: "Outbox hints acknowledged by Kafka"}),
		KafkaConsumed:     prometheus.NewCounter(prometheus.CounterOpts{Name: "im_kafka_consumed_total", Help: "Kafka hints dispatched on this gateway"}),
		KafkaErrors:       prometheus.NewCounter(prometheus.CounterOpts{Name: "im_kafka_errors_total", Help: "Kafka publish or consumer failures"}),
		RPCRequests:       prometheus.NewCounter(prometheus.CounterOpts{Name: "im_rpc_requests_total", Help: "Authenticated gateway RPC calls"}),
		SyncErrors:        prometheus.NewCounter(prometheus.CounterOpts{Name: "im_ws_sync_errors_total", Help: "Event synchronization failures, including internally retried RPC errors"}),
		Registry:          reg,
	}
	reg.MustRegister(m.SyncErrors, m.Connections, m.Slow, m.Failures, m.Latency, m.SyncLatency, m.EventAge, m.WriteQueueLatency, m.KafkaPublished, m.KafkaConsumed, m.KafkaErrors, m.RPCRequests)
	reg.MustRegister(m.OutboxDirectQueued, m.OutboxDirectFallback)
	reg.MustRegister(m.KafkaLag)
	reg.MustRegister(m.SyncLookupBatches, m.SyncLookupTasks)
	return m
}

func (g *Gateway) OperationalHandler() http.Handler {
	return operationalHandler(g.Metrics, g.dependenciesReady)
}

func (s *Service) OperationalHandler() http.Handler {
	return operationalHandler(s.Metrics, s.dependenciesReady)
}

func operationalHandler(metrics Metrics, ready func(context.Context) error) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, 200, M{"status": "ok"}) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		if ready(ctx) != nil {
			writeJSON(w, 503, M{"status": "unavailable"})
			return
		}
		writeJSON(w, 200, M{"status": "ready"})
	})
	mux.Handle("GET /metrics", promhttp.HandlerFor(metrics.Registry, promhttp.HandlerOpts{}))

	return mux
}

func (s *Service) dependenciesReady(ctx context.Context) error {
	if err := s.DB.QueryRowContext(ctx, "SELECT version FROM schema_migrations WHERE version=?", len(migrations.Ordered)).Scan(new(int)); err != nil {
		return err
	}
	return s.Redis.Ping(ctx).Err()
}

func (s *Service) workerReady(ctx context.Context) error {
	if err := s.dependenciesReady(ctx); err != nil {
		return err
	}
	return s.Objects.Ready(ctx)
}
