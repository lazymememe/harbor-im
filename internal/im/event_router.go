package im

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

func gatewayChannel(namespace, gatewayID string) string {
	return namespace + ":im:gateway:" + gatewayID + ":events"
}

func (h *Hub) receiveGatewayEvents(ctx context.Context) error {
	channel := gatewayChannel(h.s.Config.Namespace, h.s.instanceID)

	sub := h.s.Redis.Subscribe(ctx, channel)
	defer sub.Close()

	reply, err := sub.ReceiveTimeout(ctx, 2*time.Second)
	if err != nil {
		return err
	}

	subscription, ok := reply.(*redis.Subscription)
	if !ok || subscription.Kind != "subscribe" ||
		subscription.Channel != channel {
		return errors.New("invalid gateway subscription")
	}

	messages := sub.Channel(
		redis.WithChannelSize(256),
		redis.WithChannelSendTimeout(time.Second),
	)

	for {
		select {
		case <-ctx.Done():
			return nil

		case message, ok := <-messages:
			if !ok {
				return errors.New("gateway subscription closed")
			}

			var hint EventHint
			if err := json.Unmarshal(
				[]byte(message.Payload),
				&hint,
			); err != nil {
				continue
			}

			if hint.Namespace != h.s.Config.Namespace ||
				hint.UserID <= 0 ||
				hint.Cursor <= 0 {
				continue
			}

			// Each socket uses its own cursor to pull durable events from Business.
			h.wakeUser(hint.UserID)
		}
	}
}

func (h *Hub) consumeGatewayEvents(ctx context.Context) {
	for ctx.Err() == nil {
		err := h.receiveGatewayEvents(ctx)

		if ctx.Err() != nil {
			return
		}

		if err != nil {
			h.s.Log.Error(
				"gateway subscription restarting",
				"error_class", errorClass(err),
			)
		}

		timer := time.NewTimer(time.Second)

		select {
		case <-ctx.Done():
			timer.Stop()
			return

		case <-timer.C:
		}
	}
}

func (h *Hub) routeEvent(
	ctx context.Context,
	hint EventHint,
) error {
	routeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	payload, err := json.Marshal(hint)
	if err != nil {
		return err
	}

	gateways, err := h.s.routes.gateways(routeCtx, hint.UserID)
	if err != nil {
		return err
	}

	pipe := h.s.Redis.Pipeline()

	for _, gatewayID := range gateways {
		pipe.Publish(
			routeCtx,
			gatewayChannel(
				hint.Namespace,
				gatewayID,
			),
			payload,
		)
	}

	// A stale route can yield zero subscribers. Periodic sync covers missed hints.
	_, err = pipe.Exec(routeCtx)
	return err
}

// routeEvents coalesces wakeups, then pipelines the route lookups and the
// publishes separately. A partial publish may be replayed by Kafka.
func (h *Hub) routeEvents(
	ctx context.Context,
	hints []EventHint,
) error {
	routeCtx, cancel := context.WithTimeout(
		ctx,
		2*time.Second,
	)
	defer cancel()

	hints = mergeEventHints(hints)

	userIDs := make([]int64, 0, len(hints))

	for _, hint := range hints {
		userIDs = append(userIDs, hint.UserID)
	}

	routes, err := h.s.routes.gatewaysBatch(
		routeCtx,
		userIDs,
	)
	if err != nil {
		return err
	}

	pipe := h.s.Redis.Pipeline()

	for _, hint := range hints {
		payload, err := json.Marshal(hint)
		if err != nil {
			return err
		}

		for _, gatewayID := range routes[hint.UserID] {
			pipe.Publish(
				routeCtx,
				gatewayChannel(
					hint.Namespace,
					gatewayID,
				),
				payload,
			)
		}
	}

	_, err = pipe.Exec(routeCtx)
	return err
}
