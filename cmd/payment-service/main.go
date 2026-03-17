// Payment Service — Kafka consumer that processes payments for orders.
//
// Flow:
//
//	Consume "order.placed"
//	  → deserialise OrderPlaced event
//	  → call processPayment() (simulated with 80% success rate)
//	  → on success: publish PaymentResult{Success: true}  to "payment.result"
//	  → on failure: retry up to 3 times with back-off
//	  → on exhausted retries: publish DLQMessage to "order.dlq"
//
// Delivery semantics: at-least-once.
// Idempotency: a processedOrders map deduplicates re-deliveries.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/IBM/sarama"
	"go.uber.org/zap"

	"kafka-order-system/internal/events"
	kafkaclient "kafka-order-system/internal/kafka"
)

// ── Idempotency store ────────────────────────────────────────────────────────
// Tracks which order IDs have already been successfully processed.
// This prevents double-charging a customer if Kafka re-delivers a message
// (e.g. the consumer committed the offset but the process crashed first).
//
// In production: use Redis or a database for persistence across restarts.

type IdempotencyStore struct {
	mu          sync.RWMutex
	processedIDs map[string]bool
}

func NewIdempotencyStore() *IdempotencyStore {
	return &IdempotencyStore{processedIDs: make(map[string]bool)}
}

func (s *IdempotencyStore) IsProcessed(id string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.processedIDs[id]
}

func (s *IdempotencyStore) MarkProcessed(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.processedIDs[id] = true
}

// ── Payment processor ────────────────────────────────────────────────────────

type PaymentProcessor struct {
	producer    *kafkaclient.Producer
	idempotency *IdempotencyStore
	logger      *zap.Logger
}

// Handle is the MessageHandler passed to the ConsumerGroup.
// It is called once per Kafka message.
func (p *PaymentProcessor) Handle(msg *sarama.ConsumerMessage) error {
	// ── Step 1: Deserialise ──────────────────────────────────────────────
	var order events.OrderPlaced
	if err := json.Unmarshal(msg.Value, &order); err != nil {
		// Permanent failure: malformed JSON will never be valid.
		// Log it and return nil so the ConsumerGroup does NOT retry it.
		// The ConsumerGroup will still send it to the DLQ via the outer error path,
		// but we want to skip the retry loop for this class of error.
		p.logger.Error("Malformed OrderPlaced message — skipping",
			zap.Int32("partition", msg.Partition),
			zap.Int64("offset", msg.Offset),
			zap.ByteString("raw_value", msg.Value),
			zap.Error(err),
		)
		return nil // do NOT retry
	}

	// ── Step 2: Idempotency check ────────────────────────────────────────
	// If we have already processed this order (e.g. Kafka re-delivered it
	// after a crash), skip silently. This is the "check-then-act" pattern.
	if p.idempotency.IsProcessed(order.OrderID) {
		p.logger.Info("Duplicate message — already processed, skipping",
			zap.String("order_id", order.OrderID),
		)
		return nil // idempotent skip
	}

	p.logger.Info("Processing payment",
		zap.String("order_id", order.OrderID),
		zap.String("customer_id", order.CustomerID),
		zap.String("product", order.Product),
		zap.Float64("amount", order.Amount),
		zap.Int32("partition", msg.Partition),
		zap.Int64("offset", msg.Offset),
	)

	// ── Step 3: Charge the customer ──────────────────────────────────────
	if err := p.chargeCustomer(order); err != nil {
		// Transient failure — the ConsumerGroup retry loop will back off
		// and call Handle again. We return the error so it knows to retry.
		p.logger.Warn("Payment charge failed",
			zap.String("order_id", order.OrderID),
			zap.Error(err),
		)
		return err // signal: please retry
	}

	// ── Step 4: Publish success result ───────────────────────────────────
	result := events.PaymentResult{
		OrderID:     order.OrderID,
		CustomerID:  order.CustomerID,
		Success:     true,
		ProcessedAt: time.Now(),
	}
	if _, _, err := p.producer.Publish(events.TopicPaymentResult, order.CustomerID, result); err != nil {
		// Treat a publish failure as a transient error so it gets retried.
		return fmt.Errorf("publishing PaymentResult: %w", err)
	}

	// ── Step 5: Record that this order is done ───────────────────────────
	// Do this LAST, after the result is published, to avoid the scenario
	// where we mark it as processed but the publish fails.
	p.idempotency.MarkProcessed(order.OrderID)

	p.logger.Info("Payment succeeded",
		zap.String("order_id", order.OrderID),
		zap.Float64("amount", order.Amount),
	)
	return nil
}

// chargeCustomer simulates calling a payment gateway.
// In production this would call Stripe, Adyen, etc.
//
// It returns an error ~20% of the time to demonstrate the retry + DLQ path.
func (p *PaymentProcessor) chargeCustomer(order events.OrderPlaced) error {
	// Simulate network latency (50–150 ms).
	time.Sleep(time.Duration(50+rand.Intn(100)) * time.Millisecond)

	// 80% success rate.
	if rand.Float32() < 0.8 {
		return nil
	}

	// Simulate various transient failures.
	failures := []string{
		"payment gateway timeout",
		"insufficient funds",
		"card declined by issuer",
		"3DS authentication required",
	}
	return fmt.Errorf("charge failed for order %s: %s",
		order.OrderID,
		failures[rand.Intn(len(failures))],
	)
}

// ── main ─────────────────────────────────────────────────────────────────────

func main() {
	// ── Logger ───────────────────────────────────────────────────────────
	logger, _ := zap.NewDevelopment()
	defer logger.Sync()

	// ── Config from environment ──────────────────────────────────────────
	brokers := envOrDefault("KAFKA_BROKERS", "localhost:9092")
	brokerList := strings.Split(brokers, ",")

	logger.Info("Starting Payment Service", zap.Strings("brokers", brokerList))

	// ── Kafka producer (for publishing PaymentResult and DLQ messages) ───
	producer, err := kafkaclient.NewProducer(brokerList, logger)
	if err != nil {
		logger.Fatal("Failed to create Kafka producer", zap.Error(err))
	}
	defer func() {
		if err := producer.Close(); err != nil {
			logger.Error("Error closing producer", zap.Error(err))
		}
	}()

	// ── Payment processor ────────────────────────────────────────────────
	processor := &PaymentProcessor{
		producer:    producer,
		idempotency: NewIdempotencyStore(),
		logger:      logger,
	}

	// ── Kafka consumer group ─────────────────────────────────────────────
	consumer, err := kafkaclient.NewConsumerGroup(
		kafkaclient.ConsumerGroupConfig{
			Brokers:    brokerList,
			GroupID:    "payment-service",
			Topics:     []string{events.TopicOrderPlaced},
			MaxRetries: 3,
			DLQTopic:   events.TopicOrderDLQ,
		},
		processor.Handle,
		producer, // used by the ConsumerGroup to publish DLQ messages
		logger,
	)
	if err != nil {
		logger.Fatal("Failed to create consumer group", zap.Error(err))
	}

	// ── Graceful shutdown ────────────────────────────────────────────────
	ctx, cancel := context.WithCancel(context.Background())

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGTERM, syscall.SIGINT)

	// Listen for shutdown in a separate goroutine so we can start consuming below.
	go func() {
		sig := <-sigChan
		logger.Info("Shutdown signal received",
			zap.String("signal", sig.String()),
		)
		// Cancelling ctx causes consumer.Start() to return on the next rebalance.
		cancel()
	}()

	// ── Start consuming ──────────────────────────────────────────────────
	// This blocks until ctx is cancelled.
	logger.Info("Payment Service ready, waiting for orders...")
	if err := consumer.Start(ctx, []string{events.TopicOrderPlaced}); err != nil {
		logger.Error("Consumer stopped with error", zap.Error(err))
	}

	// Drain: give the consumer group 5 seconds to commit pending offsets.
	consumer.Close()
	logger.Info("Payment Service shut down cleanly")
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
