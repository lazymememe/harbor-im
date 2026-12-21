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

// Each API node MUST have a different group; sharing a group would load-balance
// rather than broadcast hints across nodes. Commit only after local dispatch.
func (k *KafkaEvents) Consume(ctx context.Context, group string, handle func(EventHint)) error {
	if group == "" {
		return errors.New("KAFKA_GROUP_ID is required for an API node")
	}
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: k.brokers, Topic: k.topic, GroupID: k.namespace + "." + group,
		MinBytes: 1, MaxBytes: 1 << 20, MaxWait: 100 * time.Millisecond, QueueCapacity: 128, StartOffset: kafka.FirstOffset,
		// Checkpoint after local dispatch without serializing every hint on a
		// coordinator round trip. Replayed hints are safe; MySQL cursors persist.
		CommitInterval: 100 * time.Millisecond, SessionTimeout: 6 * time.Second, HeartbeatInterval: time.Second,
		Dialer: &kafka.Dialer{Timeout: 2 * time.Second}, ReadBackoffMin: 100 * time.Millisecond, ReadBackoffMax: time.Second,
	})
	defer reader.Close()
	for {
		message, err := reader.FetchMessage(ctx)
		if err != nil {
			return err
		}
		var hint EventHint
		// Invalid records and other deployment namespaces are ignored and committed;
		// they cannot invent persistent events or bypass current resource permissions.
		if json.Unmarshal(message.Value, &hint) == nil && hint.Namespace == k.namespace && hint.UserID > 0 && hint.Cursor > 0 {
			if k.observeLag != nil && !message.Time.IsZero() {
				k.observeLag(max(0, time.Since(message.Time)))
			}
			handle(hint)
		}
		if err = reader.CommitMessages(ctx, message); err != nil {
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
	// Controller acceptance precedes broker metadata propagation. Wait for
	// advertised leaders, rather than relying on an incidental publish delay.
	for {
		partitions, err := conn.ReadPartitions(k.topic)
		ready := err == nil && len(partitions) != 0
		for _, partition := range partitions {
			if partition.Leader.ID < 0 || partition.Leader.Host == "" || partition.Leader.Port <= 0 {
				ready = false
			}
		}
		if ready {
			return nil
		}
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (h *Hub) consumeKafka(ctx context.Context) {
	for ctx.Err() == nil {
		err := h.s.kafka.Consume(ctx, h.s.Config.KafkaGroup, func(hint EventHint) {
			h.s.Metrics.KafkaConsumed.Inc()
			h.wakeUser(hint.UserID)
		})
		if err != nil && ctx.Err() == nil {
			h.s.Metrics.KafkaErrors.Inc()
			h.s.Log.Error("kafka consumer restarting", "error_class", errorClass(err))
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
		timer.Stop()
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
