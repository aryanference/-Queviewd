.PHONY: producer worker build up down tidy vet test-enqueue test-schedule test-metrics help

# ── Local development ─────────────────────────────────────────────

## producer: Run the producer service locally (requires Redis on localhost:6379)
producer:
	go run ./cmd/producer

## worker: Run the worker service locally (requires Redis on localhost:6379)
worker:
	go run ./cmd/worker

## build: Compile both binaries into ./bin/
build:
	@mkdir -p bin
	go build -o bin/producer.exe ./cmd/producer
	go build -o bin/worker.exe ./cmd/worker
	@echo "Binaries written to ./bin/"

# ── Docker ────────────────────────────────────────────────────────

## up: Start Redis + producer + worker via Docker Compose
up:
	docker-compose up --build

## down: Stop and remove all containers
down:
	docker-compose down -v

# ── Code quality ─────────────────────────────────────────────────

## tidy: Tidy and vendor Go modules
tidy:
	go mod tidy

## vet: Run go vet on all packages
vet:
	go vet ./...

# ── Quick test commands (requires running producer on :8080) ──────

## test-enqueue: Enqueue a send_email job (HIGH priority)
test-enqueue:
	curl -s -X POST http://localhost:8082/enqueue \
	  -H "Content-Type: application/json" \
	  -H "X-Api-Key: dev-secret" \
	  -d '{"type":"send_email","payload":{"to":"aryan@example.com","subject":"Hello from Queviewd","body":"It works!"},"max_retries":3}' | \
	  python -m json.tool 2>/dev/null || cat

## test-enqueue-image: Enqueue a resize_image job (NORMAL priority)
test-enqueue-image:
	curl -s -X POST http://localhost:8082/enqueue \
	  -H "Content-Type: application/json" \
	  -H "X-Api-Key: dev-secret" \
	  -d '{"type":"resize_image","payload":{"src":"/uploads/photo.jpg","new_x":800,"new_y":600,"format":"webp"},"max_retries":2}' | \
	  python -m json.tool 2>/dev/null || cat

## test-enqueue-pdf: Enqueue a generate_pdf job (LOW priority)
test-enqueue-pdf:
	curl -s -X POST http://localhost:8082/enqueue \
	  -H "Content-Type: application/json" \
	  -H "X-Api-Key: dev-secret" \
	  -d '{"type":"generate_pdf","payload":{"template":"invoice","output_path":"/tmp/invoice-001.pdf","data":{"customer":"Aryan","amount":499}},"max_retries":2}' | \
	  python -m json.tool 2>/dev/null || cat

## test-schedule: Schedule an email job 2 minutes from now
test-schedule:
	@RUN_AT=$$(powershell -Command "(Get-Date).AddMinutes(2).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')" 2>/dev/null || date -u -d '+2 minutes' '+%Y-%m-%dT%H:%M:%SZ' 2>/dev/null || date -u -v+2M '+%Y-%m-%dT%H:%M:%SZ'); \
	curl -s -X POST http://localhost:8082/schedule \
	  -H "Content-Type: application/json" \
	  -H "X-Api-Key: dev-secret" \
	  -d "{\"type\":\"send_email\",\"payload\":{\"to\":\"aryan@example.com\",\"subject\":\"Scheduled test\"},\"run_at\":\"$$RUN_AT\"}" | \
	  python -m json.tool 2>/dev/null || cat

## test-metrics: View worker metrics
test-metrics:
	curl -s http://localhost:8083/metrics | python -m json.tool 2>/dev/null || cat

## test-health: Check producer health
test-health:
	curl -s http://localhost:8082/health | python -m json.tool 2>/dev/null || cat

## help: List all available targets
help:
	@grep -E '^##' Makefile | sed 's/## /  make /'
