package im

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
)

type EventHint struct {
	Namespace string `json:"namespace"`
	UserID    int64  `json:"user_id"`
	Cursor    int64  `json:"cursor"`
}

// Kafka carries durable wakeup hints, never message bodies or authorization.
// Committed SQL events are authoritative.
// Duplicate and out-of-order hints are harmless.
type KafkaEvents struct {
	observeLag       func(time.Duration)
	transport        *kafka.Transport
	brokers          []string
	topic, namespace string
	writer           interface {
		WriteMessages(context.Context, ...kafka.Message) error
		Close() error
	}
}

func newKafkaEvents(c Config) *KafkaEvents {
	brokers := strings.Split(c.KafkaBrokers, ",")
	for i := range brokers {
		brokers[i] = strings.TrimSpace(brokers[i])
	}
	// Topic initialization must not inherit an older process-global metadata
	// snapshot from another KafkaEvents instance using the same brokers.
	transport := &kafka.Transport{MetadataTopics: []string{c.KafkaTopic}}
	return &KafkaEvents{transport: transport, brokers: brokers, topic: c.KafkaTopic, namespace: c.Namespace, writer: &kafka.Writer{
		Addr: kafka.TCP(brokers...), Topic: c.KafkaTopic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll,
		Transport:    transport,
		BatchTimeout: time.Millisecond, ReadTimeout: 2 * time.Second, WriteTimeout: 2 * time.Second, MaxAttempts: 1,
	}}
}

func (k *KafkaEvents) Close() error {
	err := k.writer.Close()
	if k.transport != nil {
		k.transport.CloseIdleConnections()
	}
	return err
}

func (k *KafkaEvents) Publish(ctx context.Context, uid, cursor int64) error {
	payload, err := json.Marshal(EventHint{Namespace: k.namespace, UserID: uid, Cursor: cursor})
	if err != nil {
		return err
	}
	return k.writer.WriteMessages(ctx, kafka.Message{Key: []byte(k.namespace + ":" + strconv.FormatInt(uid, 10)), Value: payload})
}

func (k *KafkaEvents) newReader(group string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{Brokers: k.brokers, Topic: k.topic, GroupID: k.namespace + "." + group,
		MinBytes: 1, MaxBytes: 1 << 20, MaxWait: 100 * time.Millisecond, QueueCapacity: 128, StartOffset: kafka.FirstOffset,
		// Checkpoint after dispatch without serializing every hint on a
		// coordinator round trip. Replayed hints are safe; MySQL cursors persist.
		CommitInterval: 100 * time.Millisecond, SessionTimeout: 6 * time.Second, HeartbeatInterval: time.Second,
		Dialer: &kafka.Dialer{Timeout: 2 * time.Second}, ReadBackoffMin: 100 * time.Millisecond, ReadBackoffMax: time.Second,
	})
}

func (k *KafkaEvents) decodeHint(message kafka.Message) (EventHint, bool) {
	var hint EventHint
	if json.Unmarshal(message.Value, &hint) != nil || hint.Namespace != k.namespace || hint.UserID <= 0 || hint.Cursor <= 0 {
		return EventHint{}, false
	}
	if k.observeLag != nil && !message.Time.IsZero() {
		k.observeLag(max(0, time.Since(message.Time)))
	}
	return hint, true
}

// Consume checkpoints one record at a time after successful dispatch. Broadcast
// gateways use separate groups, while targeted gateways share a routing group.
func (k *KafkaEvents) Consume(ctx context.Context, group string, handle func(context.Context, EventHint) error) error {
	if group == "" {
		return errors.New("consumer group is required")
	}
	reader := k.newReader(group)
	defer reader.Close()
	for {
		message, err := reader.FetchMessage(ctx)
		if err != nil {
			return err
		}
		// Invalid records and other deployment namespaces are ignored and committed;
		// they cannot invent persistent events or bypass current resource permissions.
		if hint, ok := k.decodeHint(message); ok {
			if err := handle(ctx, hint); err != nil {
				return err
			}
		}
		if err = reader.CommitMessages(ctx, message); err != nil {
			return err
		}
	}
}

// ConsumeBatch checkpoints the original Kafka records only after the entire
// batch succeeds. A failed dispatch can replay hints already sent to Redis.
func (k *KafkaEvents) ConsumeBatch(ctx context.Context, group string, handle func(context.Context, []EventHint) error) error {
	if group == "" {
		return errors.New("consumer group is required")
	}
	reader := k.newReader(group)
	defer reader.Close()
	for {
		messages, err := fetchHintBatch(ctx, reader)
		if err != nil {
			return err
		}
		hints := make([]EventHint, 0, len(messages))
		for _, message := range messages {
			if hint, ok := k.decodeHint(message); ok {
				hints = append(hints, hint)
			}
		}
		if len(hints) > 0 {
			if err := handle(ctx, hints); err != nil {
				return err
			}
		}
		// Commit source records, including filtered hints, so each partition
		// advances past every fetched record only after dispatch succeeds.
		if err := reader.CommitMessages(ctx, messages...); err != nil {
			return err
		}
	}
}

// EnsureTopic is an explicit initialization command, never an API-side implicit
// topic creation. Production clusters should pre-provision replication/config.
func (k *KafkaEvents) EnsureTopic(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	conn, err := kafka.DialContext(ctx, "tcp", k.brokers[0])
	if err != nil {
		return err
	}
	defer conn.Close()
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	controller, err := conn.Controller()
	if err != nil {
		return err
	}
	admin, err := kafka.DialContext(ctx, "tcp", net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port)))
	if err != nil {
		return err
	}
	defer admin.Close()
	if deadline, ok := ctx.Deadline(); ok {
		_ = admin.SetDeadline(deadline)
	}
	if err := admin.CreateTopics(kafka.TopicConfig{
		Topic:             k.topic,
		NumPartitions:     3,
		ReplicationFactor: 1,
		ConfigEntries:     []kafka.ConfigEntry{{ConfigName: "retention.ms", ConfigValue: "86400000"}},
	}); err != nil {
		return err
	}
	if k.transport != nil {
		k.transport.CloseIdleConnections()
	}
	// A broker can advertise a leader before it serves the partition.
	// Probe each leader without writing synthetic events.
	for {
		partitions, err := conn.ReadPartitions(k.topic)
		ready := err == nil && len(partitions) != 0
		for _, partition := range partitions {
			if partition.Leader.ID < 0 || partition.Leader.Host == "" || partition.Leader.Port <= 0 {
				ready = false
				break
			}
			if err = k.checkLeader(ctx, partition); err != nil {
				ready = false
				break
			}
		}
		if ready {
			return nil
		}
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return errors.Join(ctx.Err(), err)
		case <-timer.C:
		}
	}
}

func (k *KafkaEvents) checkLeader(ctx context.Context, partition kafka.Partition) error {
	conn, err := kafka.DialPartition(ctx, "tcp", k.brokers[0], partition)
	if err != nil {
		return err
	}
	defer conn.Close()
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return err
		}
	}
	_, err = conn.ReadLastOffset()
	return err
}

// Targeted gateways share one group per namespace. Both batch sizes use the
// same offsets, so toggling batching preserves the consumer's progress.
const sharedEventRouterGroup = "event-router-v1"

func (h *Hub) consumeKafka(ctx context.Context) {
	group := h.s.Config.KafkaGroup
	targeted := h.s.Config.KafkaTargetedRouting
	if targeted {
		group = sharedEventRouterGroup
	}
	handleHint := func(ctx context.Context, hint EventHint) error {
		if targeted {
			if err := h.routeEvent(ctx, hint); err != nil {
				return err
			}
		} else {
			h.wakeUser(hint.UserID)
		}
		h.s.Metrics.KafkaConsumed.Inc()
		return nil
	}
	handleBatch := func(ctx context.Context, hints []EventHint) error {
		if err := h.routeEvents(ctx, hints); err != nil {
			return err
		}
		h.s.Metrics.KafkaConsumed.Add(float64(len(hints)))
		return nil
	}

	for ctx.Err() == nil {
		var err error
		if targeted && h.s.Config.KafkaRouteBatching {
			err = h.s.kafka.ConsumeBatch(ctx, group, handleBatch)
		} else {
			err = h.s.kafka.Consume(ctx, group, handleHint)
		}

		if err != nil && ctx.Err() == nil {
			h.s.Metrics.KafkaErrors.Inc()
			h.s.Log.Error(
				"kafka consumer restarting",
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

func InitKafka(ctx context.Context, c Config) error {
	if err := validateKafkaConfig(c); err != nil {
		return err
	}
	events := newKafkaEvents(c)
	defer events.Close()
	return initKafka(ctx, events)
}

func (s *Service) InitKafka(ctx context.Context) error {
	if s.kafka == nil {
		return errors.New("KAFKA_BROKERS is required")
	}
	return initKafka(ctx, s.kafka)
}

func initKafka(ctx context.Context, events *KafkaEvents) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	return events.EnsureTopic(ctx)
}

func (k *KafkaEvents) PublishBatch(ctx context.Context, hints []EventHint) error {
	messages := make([]kafka.Message, 0, len(hints))
	for _, h := range hints {
		payload, err := json.Marshal(h)
		if err != nil {
			return err
		}
		messages = append(messages, kafka.Message{Key: []byte(k.namespace + ":" + strconv.FormatInt(h.UserID, 10)), Value: payload})
	}
	return k.writer.WriteMessages(ctx, messages...)
}

const (
	routeBatchSize = 64
	routeBatchWait = 2 * time.Millisecond
)

func fetchHintBatch(
	ctx context.Context,
	reader *kafka.Reader,
) ([]kafka.Message, error) {
	// Start the collection window after the first record arrives.
	first, err := reader.FetchMessage(ctx)
	if err != nil {
		return nil, err
	}

	batch := make([]kafka.Message, 0, routeBatchSize)
	batch = append(batch, first)

	batchCtx, cancel := context.WithTimeout(ctx, routeBatchWait)
	defer cancel()

	for len(batch) < routeBatchSize {
		msg, err := reader.FetchMessage(batchCtx)
		if err != nil {
			if ctx.Err() == nil &&
				batchCtx.Err() == context.DeadlineExceeded &&
				errors.Is(err, context.DeadlineExceeded) {
				break
			}
			return nil, err
		}
		batch = append(batch, msg)
	}
	return batch, nil
}

// A single wakeup is enough for a user because sockets pull from their own
// cursors. Preserve the highest hint cursor when coalescing.
func mergeEventHints(hints []EventHint) []EventHint {
	merged := make(map[int64]EventHint, len(hints))

	for _, hint := range hints {
		current, exists := merged[hint.UserID]

		if !exists || hint.Cursor > current.Cursor {
			merged[hint.UserID] = hint
		}
	}

	result := make([]EventHint, 0, len(merged))

	for _, hint := range merged {
		result = append(result, hint)
	}

	return result
}
