package im

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

// Use real Kafka and Redis but local socket wake channels so periodic SQL
// synchronization cannot conceal a broken notification route.
func testKafkaTargetedGatewayRouting(t *testing.T, c Config) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	suffix := "-targeted-" + id()
	c.KafkaTopic += suffix
	c.Namespace += suffix
	c.KafkaTargetedRouting = true
	if err := InitKafka(ctx, c); err != nil {
		t.Fatal(err)
	}
	c.KafkaGroup = "legacy-first"
	first, err := OpenGateway(c)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	c.KafkaGroup = "legacy-second"
	second, err := OpenGateway(c)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	h1, h2 := NewHub(first), NewHub(second)

	register := func(h *Hub, uid int64) *socket {
		t.Helper()
		s := &socket{actor: Actor{UserID: uid, SessionID: id()}, id: id(), ctx: ctx, wake: make(chan struct{}, 1)}
		if accepted, _ := h.register(s); !accepted {
			t.Fatal("socket rejected")
		}
		h.presence(s)
		return s
	}
	const uid, otherUID, offlineUID = 1001, 1002, 1003
	a, b := register(h1, uid), register(h2, uid)
	other := register(h2, otherUID)
	gateways, err := first.routes.gateways(ctx, uid)
	if err != nil || len(gateways) != 2 {
		t.Fatal("both connection routes must be registered", gateways, err)
	}

	var wg sync.WaitGroup
	defer func() {
		cancel()
		wg.Wait()
	}()
	for _, h := range []*Hub{h1, h2} {
		wg.Go(func() { h.consumeGatewayEvents(ctx) })
	}
	channel1 := gatewayChannel(c.Namespace, first.instanceID)
	channel2 := gatewayChannel(c.Namespace, second.instanceID)
	eventually(t, func() bool {
		counts, err := first.Redis.PubSubNumSub(ctx, channel1, channel2).Result()
		return err == nil && counts[channel1] == 1 && counts[channel2] == 1
	})
	for _, h := range []*Hub{h1, h2} {
		wg.Go(func() { h.consumeKafka(ctx) })
	}
	client := &kafka.Client{Addr: kafka.TCP(strings.Split(c.KafkaBrokers, ",")...), Timeout: time.Second}
	group := c.Namespace + "." + sharedEventRouterGroup
	// Wait until both consumers have joined the same group before publishing;
	// in-flight rebalances can legitimately replay hints.
	eventually(t, func() bool {
		response, err := client.DescribeGroups(ctx, &kafka.DescribeGroupsRequest{GroupIDs: []string{group}})
		return err == nil && len(response.Groups) == 1 && response.Groups[0].Error == nil &&
			response.Groups[0].GroupState == "Stable" && len(response.Groups[0].Members) == 2
	})

	publish := func(uid int64, cursor int64) {
		t.Helper()
		if err := first.kafka.Publish(ctx, uid, cursor); err != nil {
			t.Fatal(err)
		}
	}
	wake := func(s *socket) {
		t.Helper()
		select {
		case <-s.wake:
		case <-time.After(5 * time.Second):
			t.Fatal("expected targeted notification", s.actor.UserID)
		}
	}
	publish(uid, 1)
	wake(a)
	wake(b)
	if len(other.wake) != 0 {
		t.Fatal("notification woke an unrelated user")
	}
	publish(otherUID, 2)
	wake(other)
	publish(offlineUID, 3)
	eventually(t, func() bool {
		return outboxCounter(t, first.Metrics.KafkaConsumed)+outboxCounter(t, second.Metrics.KafkaConsumed) == 3
	})
	if len(a.wake) != 0 || len(b.wake) != 0 || len(other.wake) != 0 {
		t.Fatal("offline or unrelated notification woke a socket")
	}
}

func testKafkaRoutingFailureReplay(t *testing.T, events *KafkaEvents) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const uid = int64(9223372036854775601)
	if err := events.Publish(ctx, uid, 1); err != nil {
		t.Fatal(err)
	}
	group := "routing-retry-" + id()
	failure := errors.New("route failed")
	if err := events.Consume(ctx, group, func(_ context.Context, hint EventHint) error {
		if hint.UserID == uid && hint.Cursor == 1 {
			return failure
		}
		return nil
	}); !errors.Is(err, failure) {
		t.Fatal("routing failure must stop consumption before committing the hint", err)
	}
	replayed := errors.New("failed hint replayed")
	if err := events.Consume(ctx, group, func(_ context.Context, hint EventHint) error {
		if hint.UserID == uid && hint.Cursor == 1 {
			return replayed
		}
		return nil
	}); !errors.Is(err, replayed) {
		t.Fatal("failed routing hint was not replayed after consumer restart", err)
	}
}

func testKafkaBatchFailureReplay(t *testing.T, events *KafkaEvents) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const uid = int64(9223372036854775602)
	hints := make([]EventHint, routeBatchSize)
	for i := range hints {
		hints[i] = EventHint{Namespace: events.namespace, UserID: uid, Cursor: int64(i + 1)}
	}
	if err := events.PublishBatch(ctx, hints); err != nil {
		t.Fatal(err)
	}
	group := "batch-routing-retry-" + id()
	failure := errors.New("batch route failed")
	var failed []int64
	err := events.ConsumeBatch(ctx, group, func(_ context.Context, batch []EventHint) error {
		var cursors []int64
		for _, hint := range batch {
			if hint.UserID == uid {
				cursors = append(cursors, hint.Cursor)
			}
		}
		if len(cursors) < 2 {
			return nil
		}
		failed = cursors
		return failure
	})
	if !errors.Is(err, failure) {
		t.Fatal("expected a failed batch containing multiple hints", err)
	}

	replayed := errors.New("failed batch replayed")
	err = events.Consume(ctx, group, func(_ context.Context, hint EventHint) error {
		if hint.UserID != uid || hint.Cursor < failed[0] {
			return nil
		}
		if hint.Cursor != failed[0] {
			return errors.New("consumer skipped a record from the failed batch")
		}
		failed = failed[1:]
		if len(failed) == 0 {
			return replayed
		}
		return nil
	})
	if !errors.Is(err, replayed) {
		t.Fatal("expected every record from the failed batch to replay", err)
	}
}
