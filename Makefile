TEST_DATABASE_URL ?= postgres://postgres@127.0.0.1:5432/postgres?sslmode=disable
export TEST_DATABASE_URL

.PHONY: build test test-short lint up up-observability down smoke observability-check

build:
	go build -o bin/ ./cmd/...

test:
	go test -race -count=1 ./...

test-short:
	go test -short ./...

lint:
	golangci-lint run ./...

up:
	docker compose up -d --build

# The full stack plus Prometheus, Jaeger and Grafana, with tracing on.
up-observability:
	OTEL_EXPORTER_OTLP_ENDPOINT=http://jaeger:4318 TRACE_UI_URL=http://localhost:16686 \
		docker compose --profile monitoring up -d --build

down:
	docker compose --profile monitoring down -v

smoke:
	./scripts/smoke.sh

observability-check:
	./scripts/observability-check.sh
