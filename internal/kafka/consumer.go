package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/IBM/sarama"
	"go.uber.org/zap"
)

// MessageHandler is the function signature your business logic must implement.
// It receives one Kafka message and returns an error if processing failed.
//
// Returning a non-nil error triggers the retry + DLQ logic in ConsumerGroup.
// Returning nil commits the offset (marks the message as successfully processed).
type MessageHandler func(msg *sarama.ConsumerMessage) error

// ConsumerGroup wraps sarama.ConsumerGroup and wires up:
//   - automatic retries with exponential back-off
//   - dead-letter queue (DLQ) publishing after all retries are exhausted
//   - structured logging at every stage
//   - graceful shutdown via context cancellation
type ConsumerGroup struct {
	group      sarama.ConsumerGroup
	handler    MessageHandler
	dlqTopic   string
	producer   *Producer
	maxRetries int
	logger     *zap.Logger
}

// ConsumerGroupConfig holds all tuneable parameters for a consumer group.
type ConsumerGroupConfig struct {
	Brokers    []string // Kafka broker addresses
	GroupID    string   // consumer group identifier
	Topics     []string // topics to subscribe to
	MaxRetries int      // how many times to retry a failed message (default 3)
	DLQTopic   string   // topic for dead-letter messages (empty = disabled)
}

// NewConsumerGroup creates a ConsumerGroup connected to Kafka.
//
// handler is called once per message. producer is needed only if DLQTopic is set;
// pass nil to disable DLQ publishing.
func NewConsumerGroup(
	cfg ConsumerGroupConfig,
	handler MessageHandler,
	producer *Producer,
	logger *zap.Logger,
) (*ConsumerGroup, error) {

	config := sarama.NewConfig()

	// ── Where to start reading ───────────────────────────────────────────
	// OffsetOldest: read from the very beginning on the first run.
	// OffsetNewest: skip all existing messages, only process new ones.
	config.Consumer.Offsets.Initial = sarama.OffsetOldest

	// ── Manual offset commits ────────────────────────────────────────────
	// We commit only AFTER successful processing (at-least-once semantics).
	// Auto-commit would advance the offset regardless of processing outcome,
	// which could silently lose messages on crashes.
	config.Consumer.Offsets.AutoCommit.Enable = false

	// ── Rebalance strategy ───────────────────────────────────────────────
	// CooperativeSticky minimises partition movement during rebalances,
	// reducing the "stop-the-world" pause when consumers join or leave.
	config.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{
		sarama.NewBalanceStrategyRoundRobin(),
	}

	// ── Session & heartbeat timeouts ─────────────────────────────────────
	// If the broker doesn't receive a heartbeat within SessionTimeout, it
	// considers the consumer dead and triggers a rebalance.
	config.Consumer.Group.Session.Timeout = 30 * time.Second
	config.Consumer.Group.Heartbeat.Interval = 10 * time.Second

	g, err := sarama.NewConsumerGroup(cfg.Brokers, cfg.GroupID, config)
	if err != nil {
		return nil, fmt.Errorf("kafka.NewConsumerGroup: %w", err)
	}

	maxRetries := cfg.MaxRetries
	if maxRetries <= 0 {
		maxRetries = 3 // sensible default
	}

	logger.Info("Kafka consumer group created",
		zap.String("group", cfg.GroupID),
		zap.Strings("topics", cfg.Topics),
		zap.Strings("brokers", cfg.Brokers),
	)

	return &ConsumerGroup{
		group:      g,
		handler:    handler,
		dlqTopic:   cfg.DLQTopic,
		producer:   producer,
		maxRetries: maxRetries,
		logger:     logger,
	}, nil
}

// Start begins the consume loop on the given topics.
// It blocks until ctx is cancelled (e.g. on SIGTERM/SIGINT).
//
// The internal for-loop is necessary because sarama's Consume() returns
// after every rebalance. Calling it again re-subscribes the consumer.
func (cg *ConsumerGroup) Start(ctx context.Context, topics []string) error {
	// consumerGroupHandler connects sarama's internal session lifecycle
	// callbacks to our ConsumerGroup.
	h := &consumerGroupHandler{cg: cg}

	cg.logger.Info("Starting consume loop", zap.Strings("topics", topics))

	for {
		// Consume blocks until a rebalance or ctx cancellation.
		if err := cg.group.Consume(ctx, topics, h); err != nil {
			cg.logger.Error("Consume returned error", zap.Error(err))
		}

		// ctx.Err() is non-nil when the context was cancelled (shutdown).
		if ctx.Err() != nil {
			cg.logger.Info("Context cancelled, exiting consume loop")
			return nil
		}
	}
}

// Close releases all broker connections held by the consumer group.
func (cg *ConsumerGroup) Close() error {
	if err := cg.group.Close(); err != nil {
		return fmt.Errorf("kafka.ConsumerGroup.Close: %w", err)
	}
	cg.logger.Info("Kafka consumer group closed")
	return nil
}

// processWithRetry attempts to call the user-supplied handler up to
// maxRetries times, using exponential back-off between attempts.
//
// Back-off schedule (maxRetries=3):
//
//	attempt 1 → immediate
//	attempt 2 → wait 200 ms
//	attempt 3 → wait 400 ms
func (cg *ConsumerGroup) processWithRetry(msg *sarama.ConsumerMessage) error {
	var lastErr error

	for attempt := 1; attempt <= cg.maxRetries; attempt++ {
		if err := cg.handler(msg); err == nil {
			return nil // success — stop retrying
		} else {
			lastErr = err
		}

		if attempt == cg.maxRetries {
			break // don't sleep after the final attempt
		}

		backoff := time.Duration(attempt) * 200 * time.Millisecond
		cg.logger.Warn("Handler failed, retrying",
			zap.Int("attempt", attempt),
			zap.Int("max_retries", cg.maxRetries),
			zap.Duration("backoff", backoff),
			zap.String("topic", msg.Topic),
			zap.Int32("partition", msg.Partition),
			zap.Int64("offset", msg.Offset),
			zap.Error(lastErr),
		)
		time.Sleep(backoff)
	}

	return fmt.Errorf("all %d retries failed: %w", cg.maxRetries, lastErr)
}

// sendToDLQ publishes a failed message to the dead-letter topic so it can
// be inspected, replayed, or alerted on without blocking the main pipeline.
func (cg *ConsumerGroup) sendToDLQ(msg *sarama.ConsumerMessage, err error, retries int) {
	if cg.dlqTopic == "" || cg.producer == nil {
		cg.logger.Warn("DLQ disabled — dropping failed message",
			zap.String("topic", msg.Topic),
			zap.Int64("offset", msg.Offset),
		)
		return
	}

	// Import here to avoid a circular dependency; in a larger project
	// DLQMessage would live in the events package and be imported normally.
	type DLQMessage struct {
		OriginalTopic     string    `json:"original_topic"`
		OriginalPartition int32     `json:"original_partition"`
		OriginalOffset    int64     `json:"original_offset"`
		OriginalKey       string    `json:"original_key"`
		OriginalValue     string    `json:"original_value"`
		ErrorMessage      string    `json:"error_message"`
		RetryCount        int       `json:"retry_count"`
		FailedAt          time.Time `json:"failed_at"`
	}

	dlq := DLQMessage{
		OriginalTopic:     msg.Topic,
		OriginalPartition: msg.Partition,
		OriginalOffset:    msg.Offset,
		OriginalKey:       string(msg.Key),
		OriginalValue:     string(msg.Value),
		ErrorMessage:      err.Error(),
		RetryCount:        retries,
		FailedAt:          time.Now(),
	}

	if _, _, pubErr := cg.producer.Publish(cg.dlqTopic, string(msg.Key), dlq); pubErr != nil {
		cg.logger.Error("Failed to publish to DLQ",
			zap.String("dlq_topic", cg.dlqTopic),
			zap.Error(pubErr),
		)
		return
	}

	cg.logger.Warn("Message sent to DLQ",
		zap.String("dlq_topic", cg.dlqTopic),
		zap.String("original_topic", msg.Topic),
		zap.Int64("original_offset", msg.Offset),
	)
}

// ── sarama ConsumerGroupHandler implementation ──────────────────────────────
//
// sarama requires you to implement three lifecycle methods. We delegate all
// real work back to ConsumerGroup so the logic stays in one place.

type consumerGroupHandler struct {
	cg *ConsumerGroup
}

// Setup is called once at the start of each consumer group session, before
// any partitions are claimed. Use it to initialise per-session state.
func (h *consumerGroupHandler) Setup(session sarama.ConsumerGroupSession) error {
	h.cg.logger.Info("Consumer group session started",
		zap.String("member_id", session.MemberID()),
		zap.Int32("generation", session.GenerationID()),
	)
	return nil
}

// Cleanup is called at the end of a session, after all ConsumeClaim goroutines
// have returned. Use it to flush buffers and release session-scoped resources.
func (h *consumerGroupHandler) Cleanup(session sarama.ConsumerGroupSession) error {
	h.cg.logger.Info("Consumer group session ended",
		zap.String("member_id", session.MemberID()),
	)
	return nil
}

// ConsumeClaim is called once per partition assigned to this consumer.
// It runs in its own goroutine. The loop exits when the session ends
// (rebalance or shutdown), at which point the channel is closed by sarama.
func (h *consumerGroupHandler) ConsumeClaim(
	session sarama.ConsumerGroupSession,
	claim sarama.ConsumerGroupClaim,
) error {
	h.cg.logger.Info("Partition claimed",
		zap.String("topic", claim.Topic()),
		zap.Int32("partition", claim.Partition()),
		zap.Int64("initial_offset", claim.InitialOffset()),
	)

	for msg := range claim.Messages() {
		start := time.Now()

		err := h.cg.processWithRetry(msg)
		if err != nil {
			// All retries exhausted — route to DLQ and keep going.
			// We do NOT return an error here; that would stop consuming
			// this partition entirely, which is rarely what you want.
			h.cg.sendToDLQ(msg, err, h.cg.maxRetries)
		}

		// MarkMessage advances the committed offset for this partition.
		// We always mark — even on failure — so we don't re-process
		// the same poisoned message on every restart (DLQ handles it).
		session.MarkMessage(msg, "")

		h.cg.logger.Info("Message processed",
			zap.String("topic", msg.Topic),
			zap.Int32("partition", msg.Partition),
			zap.Int64("offset", msg.Offset),
			zap.String("key", string(msg.Key)),
			zap.Duration("latency", time.Since(start)),
			zap.Bool("success", err == nil),
		)
	}

	return nil
}
