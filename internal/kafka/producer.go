// Package kafka provides reusable Kafka producer and consumer wrappers
// built on top of github.com/IBM/sarama.
package kafka

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/IBM/sarama"
	"go.uber.org/zap"
)

// Producer is a thin, reusable wrapper around sarama.SyncProducer.
//
// Design decisions:
//   - SyncProducer (blocking) is used for simplicity and correctness.
//     For very high throughput (>50k msg/s) switch to AsyncProducer.
//   - Idempotent mode is enabled: if the producer retries a send,
//     the broker will deduplicate using the producer ID + sequence number.
//   - All values are serialised to JSON. For production, consider Protobuf.
type Producer struct {
	producer sarama.SyncProducer
	logger   *zap.Logger
}

// NewProducer creates and connects a new Producer.
//
// brokers: list of Kafka broker addresses, e.g. []string{"localhost:9092"}
// logger:  a zap structured logger (pass zap.NewNop() in tests)
func NewProducer(brokers []string, logger *zap.Logger) (*Producer, error) {
	config := sarama.NewConfig()

	// ── Acknowledgement strategy ─────────────────────────────────────────
	// WaitForAll: the leader waits for ALL in-sync replicas to confirm the
	// write before returning success. Safest option — no data loss even if
	// the leader crashes immediately after acknowledging.
	config.Producer.RequiredAcks = sarama.WaitForAll

	// ── Retry configuration ──────────────────────────────────────────────
	// Retry transient errors (network blips, leader elections) up to 5 times
	// with a 200 ms pause between attempts.
	config.Producer.Retry.Max = 5
	config.Producer.Retry.Backoff = 200 * time.Millisecond

	// ── Idempotent producer ──────────────────────────────────────────────
	// Guarantees that retried messages are not duplicated on the broker side.
	// Requires: RequiredAcks=WaitForAll and MaxOpenRequests=1.
	config.Producer.Idempotent = true
	config.Net.MaxOpenRequests = 1

	// ── Required for SyncProducer ────────────────────────────────────────
	// SyncProducer.SendMessage blocks until it receives either a success or
	// an error notification on these internal channels.
	config.Producer.Return.Successes = true
	config.Producer.Return.Errors = true

	// ── Compression ──────────────────────────────────────────────────────
	// Snappy gives a good balance of CPU cost vs compression ratio.
	// Remove this line if your messages are already small (<1 KB).
	config.Producer.Compression = sarama.CompressionSnappy

	p, err := sarama.NewSyncProducer(brokers, config)
	if err != nil {
		return nil, fmt.Errorf("kafka.NewProducer: connecting to brokers %v: %w", brokers, err)
	}

	logger.Info("Kafka producer connected", zap.Strings("brokers", brokers))
	return &Producer{producer: p, logger: logger}, nil
}

// Publish serialises value as JSON and sends it to the given topic.
//
// key controls partition routing: all messages with the same key land on
// the same partition, which preserves per-key ordering.
// Use a stable entity identifier (customer ID, order ID) as the key.
//
// Returns the partition and offset assigned by the broker, or an error.
func (p *Producer) Publish(topic, key string, value any) (partition int32, offset int64, err error) {
	// Serialise the event payload to JSON bytes.
	data, err := json.Marshal(value)
	if err != nil {
		return 0, 0, fmt.Errorf("kafka.Publish: marshalling value for topic %s: %w", topic, err)
	}

	msg := &sarama.ProducerMessage{
		Topic: topic,
		// StringEncoder converts the string key to []byte (Kafka key type).
		Key: sarama.StringEncoder(key),
		// ByteEncoder wraps []byte so sarama knows it is already encoded.
		Value: sarama.ByteEncoder(data),
		// Timestamp is stored in the message metadata (Kafka 0.10+).
		Timestamp: time.Now(),
	}

	partition, offset, err = p.producer.SendMessage(msg)
	if err != nil {
		p.logger.Error("Failed to publish message",
			zap.String("topic", topic),
			zap.String("key", key),
			zap.Error(err),
		)
		return 0, 0, fmt.Errorf("kafka.Publish: sending to topic %s: %w", topic, err)
	}

	p.logger.Info("Message published",
		zap.String("topic", topic),
		zap.String("key", key),
		zap.Int32("partition", partition),
		zap.Int64("offset", offset),
	)
	return partition, offset, nil
}

// Close flushes any buffered messages and releases all broker connections.
// Always call this (defer producer.Close()) to avoid goroutine/socket leaks.
func (p *Producer) Close() error {
	if err := p.producer.Close(); err != nil {
		return fmt.Errorf("kafka.Producer.Close: %w", err)
	}
	p.logger.Info("Kafka producer closed")
	return nil
}
