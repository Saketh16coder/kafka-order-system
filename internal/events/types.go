// Package events defines all Kafka topic names and event structs
// shared between services. Both producer and consumer import from here
// so the message contract is never duplicated or mismatched.
package events

import "time"

// ── Topic name constants ────────────────────────────────────────────────────
// Using constants prevents typos like "order.place" vs "order.placed".
const (
	TopicOrderPlaced   = "order.placed"   // published by Order Service
	TopicPaymentResult = "payment.result" // published by Payment Service
	TopicOrderDLQ      = "order.dlq"      // dead-letter queue for failed events
)

// ── Event structs ───────────────────────────────────────────────────────────

// OrderPlaced is published by the Order Service when a new order is created.
// It is consumed by the Payment Service to initiate payment processing.
type OrderPlaced struct {
	OrderID    string    `json:"order_id"`
	CustomerID string    `json:"customer_id"`
	Product    string    `json:"product"`
	Amount     float64   `json:"amount"`
	PlacedAt   time.Time `json:"placed_at"`
}

// PaymentResult is published by the Payment Service after processing.
// It is consumed by any downstream service (e.g. notification, fulfillment).
type PaymentResult struct {
	OrderID     string    `json:"order_id"`
	CustomerID  string    `json:"customer_id"`
	Success     bool      `json:"success"`
	Reason      string    `json:"reason,omitempty"` // populated on failure
	ProcessedAt time.Time `json:"processed_at"`
}

// DLQMessage wraps a failed message with metadata about why it failed.
// It is published to TopicOrderDLQ after all retries are exhausted.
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
