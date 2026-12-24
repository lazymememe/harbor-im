package im

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// presenceRoutes stores one sorted set per user. Each member identifies a
// gateway instance and connection, and its score is the lease expiry in ms.
type presenceRoutes struct {
	redis     *redis.Client
	namespace string
}

const (
	routeLease = 45 * time.Second
	routeTTL   = 90 * time.Second
)

func (r *presenceRoutes) key(userID int64) string {
	return fmt.Sprintf("%s:im:route:%d", r.namespace, userID)
}

func routeMember(gatewayID, connectionID string) string {
	return gatewayID + ":" + connectionID
}

// Redis supplies the clock for both renewal and lookup. Refresh expires old
// connections and renews the key TTL in the same operation.
const refreshRouteScript = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000
    + math.floor(tonumber(t[2]) / 1000)

redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
redis.call('ZADD', KEYS[1], now + tonumber(ARGV[2]), ARGV[1])
redis.call('PEXPIRE', KEYS[1], ARGV[3])

return 1
`

// refresh queues a lease renewal in the existing presence pipeline.
func (r *presenceRoutes) refresh(
	ctx context.Context,
	pipe redis.Pipeliner,
	userID int64,
	gatewayID string,
	connectionID string,
) {
	pipe.Eval(
		ctx,
		refreshRouteScript,
		[]string{r.key(userID)},
		routeMember(gatewayID, connectionID),
		routeLease.Milliseconds(),
		routeTTL.Milliseconds(),
	)
}

func (r *presenceRoutes) remove(
	ctx context.Context,
	userID int64,
	gatewayID string,
	connectionID string,
) error {
	return r.redis.ZRem(
		ctx,
		r.key(userID),
		routeMember(gatewayID, connectionID),
	).Err()
}

const lookupRouteScript = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000
    + math.floor(tonumber(t[2]) / 1000)

return redis.call(
    'ZRANGEBYSCORE',
    KEYS[1],
    '(' .. now,
    '+inf'
)
`

// gateways lists the distinct gateway instances with live connections for a user.
func (r *presenceRoutes) gateways(
	ctx context.Context,
	userID int64,
) ([]string, error) {
	members, err := r.redis.Eval(
		ctx,
		lookupRouteScript,
		[]string{r.key(userID)},
	).StringSlice()

	if err != nil {
		return nil, err
	}

	seen := make(map[string]struct{})
	gateways := make([]string, 0)

	for _, member := range members {
		gatewayID, connID, ok := strings.Cut(member, ":")
		if !ok || gatewayID == "" || connID == "" {
			continue
		}

		if _, exists := seen[gatewayID]; exists {
			continue
		}

		seen[gatewayID] = struct{}{}
		gateways = append(gateways, gatewayID)
	}

	return gateways, nil
}

// gatewaysBatch pipelines one lookup per user. A Redis error aborts routing
// so the consumer can retry the fetched Kafka records.
func (r *presenceRoutes) gatewaysBatch(
	ctx context.Context,
	userIDs []int64,
) (map[int64][]string, error) {
	pipe := r.redis.Pipeline()

	commands := make(map[int64]*redis.Cmd, len(userIDs))

	for _, userID := range userIDs {
		commands[userID] = pipe.Eval(
			ctx,
			lookupRouteScript,
			[]string{r.key(userID)})
	}

	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}

	result := make(map[int64][]string, len(userIDs))

	for userID, cmd := range commands {
		members, err := cmd.StringSlice()
		if err != nil {
			return nil, err
		}

		result[userID] = uniqueGatewayIDs(members)
	}

	return result, nil
}

func uniqueGatewayIDs(members []string) []string {
	seen := make(map[string]struct{})
	gateways := make([]string, 0)

	for _, member := range members {
		gatewayID, connID, ok := strings.Cut(member, ":")

		if !ok || gatewayID == "" || connID == "" {
			continue
		}

		if _, exists := seen[gatewayID]; exists {
			continue
		}

		seen[gatewayID] = struct{}{}
		gateways = append(gateways, gatewayID)
	}

	return gateways
}
