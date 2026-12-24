package im

import (
	"errors"
	"net"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"time"
)

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func duration(k string, d time.Duration) time.Duration {
	v := os.Getenv(k)
	if v == "" {
		return d
	}
	n, e := time.ParseDuration(v)
	if e != nil || n <= 0 {
		panic("invalid " + k)
	}
	return n
}

func workerConcurrency(key string, fallback int) int {
	n, err := strconv.Atoi(env(key, strconv.Itoa(fallback)))
	if err != nil || n < 1 || n > 64 {
		panic("invalid " + key + ": expected 1..64")
	}
	return n
}

// Config contains settings shared by gateway, business and worker processes.
type Config struct {
	// HTTP and deployment identity.
	Listen            string
	Origins           string
	Namespace         string
	TrustedProxyCIDRs string
	AssistantURL      string

	// Internal RPC.
	GRPCAddr       string
	GRPCBackend    string
	GRPCServerName string
	GRPCSecret     string
	GRPCCA         string
	GRPCCert       string
	GRPCKey        string

	// Storage and event transport.
	DSN                  string
	RedisAddr            string
	RedisPassword        string
	KafkaBrokers         string
	KafkaTopic           string
	KafkaTargetedRouting bool
	KafkaRouteBatching   bool
	KafkaGroup           string
	S3Endpoint           string
	S3Region             string
	S3Bucket             string
	S3Key                string
	S3Secret             string

	// Authorization and retention.
	AccessTTL      time.Duration
	RefreshTTL     time.Duration
	RecallWindow   time.Duration
	EventRetention time.Duration
	AdminRecall    bool

	// Delivery and resource bounds.
	SyncLookupBatching bool
	SendBatching       bool
	OutboxWorkerURL    string
	OutboxConcurrency  int
	PushConcurrency    int
	PushProvider       string
	MaxFile            int64
	QueueSize          int
}

// LoadConfig reads environment settings and applies local-development defaults.
func LoadConfig() Config {
	return Config{
		SyncLookupBatching:   env("SYNC_LOOKUP_BATCHING", "true") == "true",
		SendBatching:         env("SEND_MESSAGE_BATCHING", "true") == "true",
		OutboxWorkerURL:      env("OUTBOX_WORKER_URL", ""),
		AssistantURL:         env("ASSISTANT_URL", ""),
		GRPCAddr:             env("GRPC_ADDR", ":18090"),
		GRPCBackend:          env("GRPC_BACKEND", ""),
		GRPCSecret:           env("GRPC_SERVICE_TOKEN", ""),
		GRPCServerName:       env("GRPC_TLS_SERVER_NAME", "business"),
		GRPCCA:               env("GRPC_TLS_CA", ""),
		GRPCCert:             env("GRPC_TLS_CERT", ""),
		GRPCKey:              env("GRPC_TLS_KEY", ""),
		KafkaBrokers:         env("KAFKA_BROKERS", ""),
		KafkaTopic:           env("KAFKA_TOPIC", "harbor-im.events"),
		KafkaGroup:           env("KAFKA_GROUP_ID", ""),
		OutboxConcurrency:    workerConcurrency("OUTBOX_CONCURRENCY", 4),
		PushConcurrency:      workerConcurrency("PUSH_CONCURRENCY", 8),
		TrustedProxyCIDRs:    env("TRUSTED_PROXY_CIDRS", ""),
		Namespace:            env("REDIS_NAMESPACE", "harbor-im"),
		DSN:                  env("MYSQL_DSN", ""),
		RedisAddr:            env("REDIS_ADDR", "127.0.0.1:16379"),
		RedisPassword:        env("REDIS_PASSWORD", ""),
		Listen:               env("LISTEN_ADDR", ":8080"),
		Origins:              env("ALLOWED_ORIGINS", "http://localhost:8080,http://127.0.0.1:8080,http://localhost:18080,http://127.0.0.1:18080,http://localhost:18081,http://127.0.0.1:18081"),
		S3Endpoint:           env("S3_ENDPOINT", "http://127.0.0.1:19000"),
		S3Region:             env("S3_REGION", "us-east-1"),
		S3Bucket:             env("S3_BUCKET", "harbor-im"),
		S3Key:                env("S3_ACCESS_KEY", ""),
		S3Secret:             env("S3_SECRET_KEY", ""),
		AccessTTL:            duration("ACCESS_TTL", 15*time.Minute),
		RefreshTTL:           duration("REFRESH_TTL", 30*24*time.Hour),
		RecallWindow:         duration("RECALL_WINDOW", 2*time.Minute),
		EventRetention:       duration("EVENT_RETENTION", 24*time.Hour),
		AdminRecall:          env("ADMIN_RECALL", "true") == "true",
		MaxFile:              20 << 20,
		QueueSize:            128,
		PushProvider:         env("PUSH_PROVIDER", "local"),
		KafkaTargetedRouting: env("KAFKA_TARGETED_ROUTING", "false") == "true",
		KafkaRouteBatching:   env("KAFKA_ROUTE_BATCHING", "false") == "true",
	}
}

func validateKafkaConfig(c Config) error {
	if strings.TrimSpace(c.KafkaBrokers) == "" {
		return errors.New("KAFKA_BROKERS is required")
	}
	if strings.TrimSpace(c.KafkaTopic) == "" {
		return errors.New("KAFKA_TOPIC is required")
	}
	for _, broker := range strings.Split(c.KafkaBrokers, ",") {
		if _, _, err := net.SplitHostPort(strings.TrimSpace(broker)); err != nil {
			return errors.New("KAFKA_BROKERS must contain host:port addresses")
		}
	}
	return nil
}

func validateTrustedProxies(c Config) error {
	for _, cidr := range strings.Split(c.TrustedProxyCIDRs, ",") {
		if strings.TrimSpace(cidr) == "" {
			continue
		}
		if _, e := netip.ParsePrefix(strings.TrimSpace(cidr)); e != nil {
			return errors.New("invalid TRUSTED_PROXY_CIDRS")
		}
	}
	return nil
}
