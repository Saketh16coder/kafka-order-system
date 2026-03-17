# ─────────────────────────────────────────────────────────────────────────────
# Makefile — Kafka Order System
#
# Usage:
#   make up              start Kafka + ZooKeeper + UI
#   make down            stop and remove all containers
#   make topics          create all required Kafka topics
#   make order-service   run the Order Service (HTTP :8081)
#   make payment-service run the Payment Service
#   make send-order      send one test order via curl
#   make send-bulk       send 10 test orders
#   make get-order       fetch order status (set ORDER_ID=<id>)
#   make health          check Order Service health endpoint
#   make lag             show consumer group lag
#   make watch-dlq       tail the dead-letter queue
#   make watch-results   tail the payment.result topic
#   make list-topics     list all Kafka topics
#   make reset-offsets   reset payment-service offsets to earliest (replay)
#   make logs            tail Kafka broker logs
#   make clean           stop containers and remove volumes (wipes all data)
# ─────────────────────────────────────────────────────────────────────────────

.PHONY: up down topics order-service payment-service send-order send-bulk \
        get-order health lag watch-dlq watch-results list-topics \
        reset-offsets logs clean tidy build

# ── Config ────────────────────────────────────────────────────────────────────
BROKER         := localhost:9092
DOCKER_BROKER  := localhost:9092
ORDER_SERVICE  := http://localhost:8081

# ── Infrastructure ────────────────────────────────────────────────────────────

up:
	@echo "🐳 Starting Kafka infrastructure..."
	docker-compose up -d
	@echo "⏳ Waiting for Kafka to be healthy (up to 60s)..."
	@for i in $$(seq 1 12); do \
		if docker exec kafka kafka-topics --bootstrap-server $(DOCKER_BROKER) --list > /dev/null 2>&1; then \
			echo "✅ Kafka is ready!"; \
			break; \
		fi; \
		echo "   Attempt $$i/12 — not ready yet, waiting 5s..."; \
		sleep 5; \
	done
	@$(MAKE) topics

down:
	@echo "🛑 Stopping containers..."
	docker-compose down
	@echo "✅ Done."

clean:
	@echo "🧹 Removing containers AND volumes (all Kafka data will be lost)..."
	docker-compose down -v
	@echo "✅ Done."

logs:
	docker-compose logs -f kafka

# ── Topic management ──────────────────────────────────────────────────────────

topics:
	@echo "📋 Creating Kafka topics..."
	@docker exec kafka kafka-topics \
		--bootstrap-server $(DOCKER_BROKER) \
		--create --if-not-exists \
		--topic order.placed \
		--partitions 3 \
		--replication-factor 1
	@docker exec kafka kafka-topics \
		--bootstrap-server $(DOCKER_BROKER) \
		--create --if-not-exists \
		--topic payment.result \
		--partitions 3 \
		--replication-factor 1
	@docker exec kafka kafka-topics \
		--bootstrap-server $(DOCKER_BROKER) \
		--create --if-not-exists \
		--topic order.dlq \
		--partitions 1 \
		--replication-factor 1
	@echo "✅ Topics ready:"
	@docker exec kafka kafka-topics \
		--bootstrap-server $(DOCKER_BROKER) --list

list-topics:
	@docker exec kafka kafka-topics \
		--bootstrap-server $(DOCKER_BROKER) \
		--describe

# ── Go services ───────────────────────────────────────────────────────────────

tidy:
	go mod tidy

build:
	go build ./...

order-service:
	@echo "🚀 Starting Order Service on :8081 ..."
	KAFKA_BROKERS=$(BROKER) go run ./cmd/order-service/main.go

payment-service:
	@echo "🚀 Starting Payment Service..."
	KAFKA_BROKERS=$(BROKER) go run ./cmd/payment-service/main.go

# ── Testing ───────────────────────────────────────────────────────────────────

health:
	@echo "🏥 Checking Order Service health..."
	@curl -s $(ORDER_SERVICE)/health | python3 -m json.tool 2>/dev/null || \
		curl -s $(ORDER_SERVICE)/health

send-order:
	@echo "📦 Sending a single test order..."
	@curl -s -X POST $(ORDER_SERVICE)/orders \
		-H "Content-Type: application/json" \
		-d '{"customer_id":"cust-001","product":"Laptop Pro","amount":1299.99}' \
		| python3 -m json.tool 2>/dev/null || \
		curl -s -X POST $(ORDER_SERVICE)/orders \
			-H "Content-Type: application/json" \
			-d '{"customer_id":"cust-001","product":"Laptop Pro","amount":1299.99}'

send-bulk:
	@echo "📦 Sending 10 test orders..."
	@for i in 1 2 3 4 5 6 7 8 9 10; do \
		echo "  → Order $$i"; \
		curl -s -X POST $(ORDER_SERVICE)/orders \
			-H "Content-Type: application/json" \
			-d "{\"customer_id\":\"cust-00$$((i % 3 + 1))\",\"product\":\"Item-$$i\",\"amount\":$$((i * 15)).99}" \
			> /dev/null; \
		sleep 0.3; \
	done
	@echo "✅ 10 orders sent."

get-order:
	@if [ -z "$(ORDER_ID)" ]; then \
		echo "❌ Usage: make get-order ORDER_ID=<uuid>"; \
		exit 1; \
	fi
	@curl -s $(ORDER_SERVICE)/orders/$(ORDER_ID) \
		| python3 -m json.tool 2>/dev/null || \
		curl -s $(ORDER_SERVICE)/orders/$(ORDER_ID)

# ── Observability ─────────────────────────────────────────────────────────────

lag:
	@echo "📊 Consumer group lag for 'payment-service':"
	@docker exec kafka kafka-consumer-groups \
		--bootstrap-server $(DOCKER_BROKER) \
		--group payment-service \
		--describe

watch-dlq:
	@echo "🔍 Watching dead-letter queue (Ctrl+C to stop)..."
	@docker exec -it kafka kafka-console-consumer \
		--bootstrap-server $(DOCKER_BROKER) \
		--topic order.dlq \
		--from-beginning \
		--property print.key=true \
		--property print.timestamp=true \
		--property key.separator=" | "

watch-results:
	@echo "🔍 Watching payment.result topic (Ctrl+C to stop)..."
	@docker exec -it kafka kafka-console-consumer \
		--bootstrap-server $(DOCKER_BROKER) \
		--topic payment.result \
		--from-beginning \
		--property print.key=true \
		--property print.timestamp=true \
		--property key.separator=" | "

# ── Offset management ─────────────────────────────────────────────────────────

reset-offsets:
	@echo "⏪ Resetting payment-service offsets to earliest (replay all messages)..."
	@echo "   ⚠️  Make sure the payment-service is STOPPED before running this."
	@docker exec kafka kafka-consumer-groups \
		--bootstrap-server $(DOCKER_BROKER) \
		--group payment-service \
		--topic order.placed \
		--reset-offsets \
		--to-earliest \
		--execute
	@echo "✅ Offsets reset. Restart payment-service to replay."
