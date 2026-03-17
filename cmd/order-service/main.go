// Order Service — HTTP API that accepts new orders and publishes them to Kafka.
//
// Endpoints:
//
//	POST /orders        — place a new order
//	GET  /orders/:id    — get order status (updated by consuming payment.result)
//	GET  /health        — liveness check
//
// Flow:
//
//	HTTP POST /orders
//	  → validate request
//	  → assign order ID
//	  → publish OrderPlaced event to Kafka topic "order.placed"
//	  → return 202 Accepted with order ID
//
//	Background goroutine: consume "payment.result"
//	  → update in-memory order status map
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/IBM/sarama"
	"github.com/google/uuid"
	"go.uber.org/zap"

	"kafka-order-system/internal/events"
	kafkaclient "kafka-order-system/internal/kafka"
)

// ── In-memory order store ────────────────────────────────────────────────────
// In a real service this would be a database (Postgres, Redis, etc.).
// sync.RWMutex protects concurrent reads from the HTTP handler and
// concurrent writes from the Kafka consumer goroutine.

type OrderStatus struct {
	OrderID    string    `json:"order_id"`
	CustomerID string    `json:"customer_id"`
	Product    string    `json:"product"`
	Amount     float64   `json:"amount"`
	Status     string    `json:"status"` // "processing" | "paid" | "failed"
	Reason     string    `json:"reason,omitempty"`
	UpdatedAt  time.Time `json:"updated_at"`
}

type OrderStore struct {
	mu     sync.RWMutex
	orders map[string]*OrderStatus
}

func NewOrderStore() *OrderStore {
	return &OrderStore{orders: make(map[string]*OrderStatus)}
}

func (s *OrderStore) Set(o *OrderStatus) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.orders[o.OrderID] = o
}

func (s *OrderStore) Get(id string) (*OrderStatus, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	o, ok := s.orders[id]
	return o, ok
}

// ── HTTP handlers ────────────────────────────────────────────────────────────

type Server struct {
	producer *kafkaclient.Producer
	store    *OrderStore
	logger   *zap.Logger
}

// PlaceOrderRequest is the JSON body expected on POST /orders.
type PlaceOrderRequest struct {
	CustomerID string  `json:"customer_id"`
	Product    string  `json:"product"`
	Amount     float64 `json:"amount"`
}

// placeOrderHandler validates the request, creates an OrderPlaced event,
// publishes it to Kafka, and returns the new order ID immediately.
// The HTTP response is 202 Accepted (not 201 Created) because the order
// is not yet fully processed — payment is async.
func (s *Server) placeOrderHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
		return
	}

	// Decode and validate request body.
	var req PlaceOrderRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if strings.TrimSpace(req.CustomerID) == "" {
		s.writeError(w, http.StatusBadRequest, "customer_id is required")
		return
	}
	if strings.TrimSpace(req.Product) == "" {
		s.writeError(w, http.StatusBadRequest, "product is required")
		return
	}
	if req.Amount <= 0 {
		s.writeError(w, http.StatusBadRequest, "amount must be greater than 0")
		return
	}

	// Build the event.
	orderID := uuid.New().String()
	event := events.OrderPlaced{
		OrderID:    orderID,
		CustomerID: req.CustomerID,
		Product:    req.Product,
		Amount:     req.Amount,
		PlacedAt:   time.Now(),
	}

	// Publish to Kafka. Key = CustomerID so all orders from the same
	// customer land on the same partition (ordering guarantee).
	if _, _, err := s.producer.Publish(events.TopicOrderPlaced, event.CustomerID, event); err != nil {
		s.logger.Error("Failed to publish OrderPlaced event",
			zap.String("order_id", orderID),
			zap.Error(err),
		)
		s.writeError(w, http.StatusInternalServerError, "failed to submit order, please retry")
		return
	}

	// Persist initial status in the store so GET /orders/:id works immediately.
	s.store.Set(&OrderStatus{
		OrderID:    orderID,
		CustomerID: req.CustomerID,
		Product:    req.Product,
		Amount:     req.Amount,
		Status:     "processing",
		UpdatedAt:  time.Now(),
	})

	s.logger.Info("Order placed",
		zap.String("order_id", orderID),
		zap.String("customer_id", req.CustomerID),
		zap.String("product", req.Product),
		zap.Float64("amount", req.Amount),
	)

	s.writeJSON(w, http.StatusAccepted, map[string]string{
		"order_id": orderID,
		"status":   "processing",
		"message":  "Order received. Payment is being processed.",
	})
}

// getOrderHandler returns the current status of an order by ID.
// URL pattern: GET /orders/{id}
func (s *Server) getOrderHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
		return
	}

	// Extract the ID from the path: /orders/some-uuid
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/orders/"), "/")
	orderID := parts[0]
	if orderID == "" {
		s.writeError(w, http.StatusBadRequest, "order_id is required in path")
		return
	}

	order, ok := s.store.Get(orderID)
	if !ok {
		s.writeError(w, http.StatusNotFound, fmt.Sprintf("order %s not found", orderID))
		return
	}

	s.writeJSON(w, http.StatusOK, order)
}

// healthHandler returns a simple liveness response so load balancers and
// Kubernetes probes can verify the service is up.
func (s *Server) healthHandler(w http.ResponseWriter, r *http.Request) {
	s.writeJSON(w, http.StatusOK, map[string]string{
		"status":  "ok",
		"service": "order-service",
		"time":    time.Now().Format(time.RFC3339),
	})
}

// ── Payment result consumer ──────────────────────────────────────────────────

// paymentResultHandler is the Kafka MessageHandler for the payment.result topic.
// It updates the in-memory order store when a payment outcome is received.
func (s *Server) paymentResultHandler(msg *sarama.ConsumerMessage) error {
	var result events.PaymentResult
	if err := json.Unmarshal(msg.Value, &result); err != nil {
		// Malformed message: log and skip (do not retry — it won't fix itself).
		s.logger.Error("Failed to unmarshal PaymentResult",
			zap.Int32("partition", msg.Partition),
			zap.Int64("offset", msg.Offset),
			zap.Error(err),
		)
		return nil // return nil so we don't retry a permanently broken message
	}

	status := "paid"
	if !result.Success {
		status = "failed"
	}

	s.store.Set(&OrderStatus{
		OrderID:    result.OrderID,
		CustomerID: result.CustomerID,
		Status:     status,
		Reason:     result.Reason,
		UpdatedAt:  result.ProcessedAt,
	})

	s.logger.Info("Order status updated from payment result",
		zap.String("order_id", result.OrderID),
		zap.String("status", status),
	)
	return nil
}

// ── Helper methods ───────────────────────────────────────────────────────────

func (s *Server) writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func (s *Server) writeError(w http.ResponseWriter, code int, msg string) {
	s.writeJSON(w, code, map[string]string{"error": msg})
}

// ── main ─────────────────────────────────────────────────────────────────────

func main() {
	// ── Logger ───────────────────────────────────────────────────────────
	logger, _ := zap.NewDevelopment()
	defer logger.Sync()

	// ── Config from environment (with defaults) ──────────────────────────
	brokers := envOrDefault("KAFKA_BROKERS", "localhost:9092")
	httpAddr := envOrDefault("HTTP_ADDR", ":8081")
	brokerList := strings.Split(brokers, ",")

	logger.Info("Starting Order Service",
		zap.String("http_addr", httpAddr),
		zap.Strings("brokers", brokerList),
	)

	// ── Kafka producer ───────────────────────────────────────────────────
	producer, err := kafkaclient.NewProducer(brokerList, logger)
	if err != nil {
		logger.Fatal("Failed to create Kafka producer", zap.Error(err))
	}
	defer producer.Close()

	// ── Application state ────────────────────────────────────────────────
	store := NewOrderStore()
	srv := &Server{producer: producer, store: store, logger: logger}

	// ── Background consumer: payment.result ──────────────────────────────
	// The order service also consumes payment results to update order status.
	// This is the "read your own writes" pattern: the service that writes
	// orders also tracks their payment outcome.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	consumer, err := kafkaclient.NewConsumerGroup(
		kafkaclient.ConsumerGroupConfig{
			Brokers:    brokerList,
			GroupID:    "order-service-result-tracker",
			Topics:     []string{events.TopicPaymentResult},
			MaxRetries: 3,
			DLQTopic:   "", // no DLQ needed for status updates
		},
		srv.paymentResultHandler,
		nil, // no producer needed (DLQ disabled)
		logger,
	)
	if err != nil {
		logger.Fatal("Failed to create consumer group", zap.Error(err))
	}
	defer consumer.Close()

	// Run the consume loop in the background.
	go func() {
		if err := consumer.Start(ctx, []string{events.TopicPaymentResult}); err != nil {
			logger.Error("Consumer loop exited with error", zap.Error(err))
		}
	}()

	// ── HTTP server ──────────────────────────────────────────────────────
	mux := http.NewServeMux()
	mux.HandleFunc("/health", srv.healthHandler)
	mux.HandleFunc("/orders", srv.placeOrderHandler)
	mux.HandleFunc("/orders/", srv.getOrderHandler)

	httpServer := &http.Server{
		Addr:         httpAddr,
		Handler:      mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// Start HTTP server in a goroutine so we can listen for OS signals below.
	go func() {
		logger.Info("HTTP server listening", zap.String("addr", httpAddr))
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatal("HTTP server error", zap.Error(err))
		}
	}()

	// ── Graceful shutdown ────────────────────────────────────────────────
	// Block until we receive SIGTERM (from Kubernetes/Docker) or SIGINT (Ctrl+C).
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGTERM, syscall.SIGINT)
	sig := <-sigChan

	logger.Info("Shutdown signal received", zap.String("signal", sig.String()))

	// Give in-flight HTTP requests 15 seconds to complete.
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer shutdownCancel()

	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Error("HTTP server shutdown error", zap.Error(err))
	}

	// cancel() stops the Kafka consumer loop (deferred above).
	cancel()

	logger.Info("Order Service shut down cleanly")
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
