package im

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	pb "harbor-im/api/rpc"
)

// Gateway owns network connections, rate limits and object byte transfers.
// It has no SQL connection; all business authorization and mutations use RPC.
type Gateway struct {
	Config     Config
	Redis      *redis.Client
	Objects    *Objects
	Metrics    Metrics
	Log        *slog.Logger
	remote     *remoteBusiness
	kafka      *KafkaEvents
	instanceID string // Unique across process restarts so stale routes can expire.
	routes     *presenceRoutes
}

// OpenGateway constructs network clients without opening a SQL connection.
func OpenGateway(c Config) (*Gateway, error) {
	if strings.TrimSpace(c.GRPCBackend) == "" {
		return nil, errors.New("GRPC_BACKEND is required for a gateway")
	}
	if err := validateKafkaConfig(c); err != nil {
		return nil, err
	}
	if !c.KafkaTargetedRouting && c.KafkaGroup == "" {
		return nil, errors.New(
			"KAFKA_GROUP_ID is required in broadcast mode",
		)
	}
	if err := validateTrustedProxies(c); err != nil {
		return nil, err
	}
	if c.S3Key == "" || c.S3Secret == "" {
		return nil, errors.New("S3 credentials are required")
	}
	remote, err := newRemoteBusiness(c)
	if err != nil {
		return nil, err
	}
	c.DSN = "" // SQL credentials are neither needed nor retained by this role.
	g := &Gateway{
		Config:     c,
		Redis:      newRedisClient(c),
		Objects:    NewObjects(c),
		Metrics:    newMetrics(),
		Log:        slog.New(slog.NewJSONHandler(os.Stdout, nil)),
		remote:     remote,
		kafka:      newKafkaEvents(c),
		instanceID: id(),
	}
	g.routes = &presenceRoutes{
		redis:     g.Redis,
		namespace: g.Config.Namespace,
	}
	g.kafka.observeLag = func(age time.Duration) { g.Metrics.KafkaLag.Observe(age.Seconds()) }
	return g, nil
}

// Close releases gateway clients after its handlers and background loops stop.
func (g *Gateway) Close() {
	_ = g.remote.conn.Close()
	_ = g.kafka.Close()
	_ = g.Redis.Close()
}

func (g *Gateway) key(k string) string { return g.Config.Namespace + ":" + k }
func (g *Gateway) Authenticate(ctx context.Context, access string) (Actor, error) {
	return g.remote.authenticate(ctx, access)
}

func (g *Gateway) dependenciesReady(ctx context.Context) error {
	if err := g.Redis.Ping(ctx).Err(); err != nil {
		return err
	}
	if err := g.Objects.Ready(ctx); err != nil {
		return err
	}
	_, err := g.remote.client.Ready(ctx, &pb.ReadyRequest{})
	return err
}

func newRedisClient(c Config) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:         c.RedisAddr,
		Password:     c.RedisPassword,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
		MaxRetries:   1,
	})
}
