# Progress

Handoff notes between build runs (slot: Dec 3-4 2026, 6 runs).

## Run 1 — Dec 3, 10:40 AM (Phoenix)

Done:
- Go 1.26 module; Postgres (pgx) + NATS JetStream; schema per service; embedded migrations with advisory lock.
- Transactional outbox + relay (LISTEN/NOTIFY, advisory-lock single active relay, ordered, stop at first failure, retention cleanup).
- Inbox-based idempotent handlers; consumer runner with exponential backoff + jitter, max attempts, DLQ (dlq.<consumer>), panic and poison handling.
- Pure saga state machine (orchestration) with compensations; order API with idempotency keys and validation.
- Inventory (savepoint, SKU-ordered locking), payment (fake idempotent gateway, runtime failure-rate admin endpoint), shipping (fake carrier).
- DLQ recorder (DLQ stream -> ops.dead_letters), replay/discard store, `dlqctl` CLI.
- Dashboard (Go + embedded vanilla JS): stats, orders, saga timeline, DLQ replay/discard, scenario buttons, gateway failure slider.
- Dockerfile (one image, all binaries), docker-compose, scripts/smoke.sh, Makefile, GitHub Actions (lint, race tests with Postgres, compose smoke).
- README with architecture + saga diagrams, guarantees table, design decisions; docs/dashboard.png from the real stack.

Test status: `go test -race ./...` passes: 52 top-level tests (67 incl. subtests), including a 5,000-saga property test
and the chaos e2e test. golangci-lint: 0 issues. Local docker compose smoke test passes (all saga paths + DLQ).

Local setup notes: Postgres 16 from /usr/lib/postgresql/16/bin initdb'd into /var/tmp/pgdata, `TEST_DATABASE_URL=postgres://postgres@127.0.0.1:5432/postgres?sslmode=disable`.
Docker builds in the sandbox: build binaries locally and wrap them in a throwaway distroless image tagged `event-order-pipeline:dev`, then `docker compose up -d --no-build`.

## Run 2 — Dec 3, 4:40 PM (Phoenix)

Done:
- Saga deadlines: `deadline_at` + `timeouts` on orders, `saga.Timeout` rules (PENDING/RESERVED/PAID compensate the
  awaited step too; COMPENSATING re-sends outstanding compensations), `orders.TimeoutScanner` (SKIP LOCKED batches),
  `SAGA_STEP_TIMEOUT` / `SAGA_COMPENSATION_TIMEOUT` / `SAGA_SCAN_INTERVAL`.
- New compensation `cancel_shipment` (`cmd.shipping.cancel` / `evt.shipping.cancelled`).
- Tombstones so late commands lose to compensations: inventory `released` row; payment `voided` row + `Gateway.Void`
  (declines the charge key later, or reports an unrecorded capture which is then refunded); shipping `cancelled` row
  + `Carrier.Cancel`. Migration 0003.
- Prometheus: `internal/metrics` (consumer outcomes/latency, outbox published, saga transitions/timeouts, order
  duration, HTTP by route pattern; scrape-time DB gauges for outbox backlog/lag, orders by status, overdue orders,
  dead letters). `/metrics` on all five services. Order hooks fire after commit.
- `deploy/prometheus`: scrape config, 8 alert rules, promtool rule unit tests (CI job `prometheus-rules`),
  compose `monitoring` profile; Go test checks alerts only use exported metrics; smoke test checks `/metrics`.
- Consumer workers sharded by order id (`CONSUMER_WORKERS`, default 8) and `DB_MAX_CONNS` (pgx defaulted to CPU
  count). Benchmark: 41 -> 177 orders/s saturated; p50 36 ms at a steady 100 orders/s.
- `cmd/loadgen` + `internal/loadgen` (latency from order timestamps), migration 0004 deep-stock `SKU-STICKER`.
- README: deadlines/tombstones section, observability, benchmarks table, config, tests table.

Test status: `go test -race ./...` passes: 76 top-level tests (98 incl. subtests), e2e package run 4x in a row
without flakes. New: saga timeout property test (5,000 sagas), scanner, payment void/orphan-capture, carrier
cancel, 4 e2e timeout tests, deadline chaos run, metrics, alerts, loadgen, worker sharding. golangci-lint v2.15:
0 issues. promtool check + test rules pass. Docker compose smoke test passes (incl. /metrics).

Sandbox notes: Docker Hub returns 429; `docker pull mirror.gcr.io/library/postgres:16-alpine` (and nats, and
`mirror.gcr.io/prom/prometheus:v3.5.0`) works, then `docker tag` to the compose names. Stop the local Postgres
(port 5432) before `docker compose up`.

## Next steps

1. OpenTelemetry trace propagation through envelope headers (traceparent), one trace per order across services.
2. Grafana dashboard provisioned in the monitoring profile (throughput, latency, outbox lag, DLQ, timeouts) and a
   screenshot under load for the README.
3. Dashboard UI: show deadline / timeout count per order and a "stuck orders" panel.
4. Final run (Dec 4, 10:40 PM): polish, re-run benchmarks if anything changed, README review.
