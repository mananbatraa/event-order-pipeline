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

## Run 3 — Dec 3, 10:40 PM (Phoenix)

Done:
- `internal/tracing`: OTLP/HTTP exporter (`OTEL_EXPORTER_OTLP_ENDPOINT` / `..._TRACES_ENDPOINT`), parent-based
  ratio sampler (`OTEL_TRACES_SAMPLER_ARG`), W3C propagation helpers for map and NATS headers. Without an endpoint
  nothing is exported but context still propagates.
- One trace per order: `outbox.Enqueue` stores the caller's traceparent in the row headers; the relay starts a
  producer span per row and publishes its own context; the consumer runner starts a consumer span from the NATS
  headers (attempt, outcome, order id, stream seq; `trace_id` in logs). HTTP server spans via otelhttp (route
  pattern names; probes and /metrics not traced). Migration 0005 `orders.trace_context` so the timeout scanner's
  `saga timeout <STATE>` span joins the order's trace. Order JSON has `trace_id`.
- Dashboard: shows trace id, deadline and timeouts per order; links to Jaeger when `TRACE_UI_URL` is set;
  proxied calls carry trace context (otelhttp transport).
- Grafana 12.1 provisioning (Prometheus + Jaeger datasources) and a 22-panel pipeline dashboard;
  Go test validates JSON, datasource uids and that every query uses exported metrics.
- Compose monitoring profile: Jaeger 2.11 + Grafana; `make up-observability`.
- README: tracing section with sequence diagram, Grafana section, docs/jaeger-trace.png and docs/grafana.png
  from the real stack at 44 orders/s.

Test status: `go test -race ./...` passes: 90 top-level tests (new: 7 tracing unit, outbox/consumer/dashboard
propagation, 2 e2e trace tests, Grafana dashboard, tracing config). e2e trace tests run 3x without flakes.
golangci-lint v2.15: 0 issues. Docker compose smoke test passes with tracing on; Jaeger shows all four services
in one trace per order.

## Run 4 — Dec 4, 10:40 AM (Phoenix)

Done:
- DLQ replays now join the order's trace. Before, replay published without trace headers, so the replayed
  processing started a new orphaned trace (README claimed otherwise; a new e2e test failed against the old code).
  `dlq.Store.Replay` opens a `dlq replay` producer span parented to the dead letter's stored context, links the
  operator's request span, and publishes its own context. `tracing.CanonicalHeaders` fixes NATS' `Traceparent` key.
- Stuck orders: `orders.Store.Stuck` + `GET /v1/orders/stuck?min_age=&limit=` (overdue / timed_out / no_progress,
  most urgent first, ages on the DB clock). Dead letters expose `order_id`. Dashboard `/api/stuck` joins pending
  dead letters per order; new "Stuck orders" panel with one-click Replay. Smoke test checks the stuck listing.
- Tracing overhead benchmark (5 alternating runs, off / 100% / 10%): overhead below run-to-run noise. README table.
  Found that compose's default 10% gateway/carrier failure rates explain a ~500 ms p95 in plain runs (retry
  backoff, not a bug); documented.
- New screenshots: docs/dashboard.png (stuck panel during a gateway outage), docs/jaeger-replay.png.

Test status: `go test -race ./...` passes: 95 top-level tests (117 incl. subtests). New: TestDLQReplayJoinsOrderTrace,
TestCanonicalHeaders, TestStuckOrders, TestStuckAPI, TestStuckJoinsDeadLetters; new tests run 5x without flakes.
golangci-lint v2.15: 0 issues. Docker compose smoke test passes.

## Next steps

1. CI job that boots the monitoring profile and asserts an order's trace reaches Jaeger (query its HTTP API).
2. `dlqctl stuck` command mirroring the dashboard panel; Prometheus alert on stuck-for-too-long if not covered.
3. Final run (Dec 4, 10:40 PM): polish, README review, ALL TESTS PASSING line.
