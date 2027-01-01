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

## Run 5 — Dec 4, 4:40 PM (Phoenix)

Done:
- `dlqctl stuck [-min-age 30s] [-limit 20]`: the dashboard's stuck-orders panel for a terminal (reason, time in
  state, how far overdue, timeouts, and the pending dead letters blocking each order). Smoke test runs it in compose.
- `eop_orders_oldest_inflight_seconds` scrape-time gauge (age since creation of the oldest non-terminal order) and
  alert `EOPOrderStuckInFlight` (> 10 min for 5m, runbook points at `dlqctl stuck`) with a promtool unit test;
  "Oldest in-flight order" stat on the Grafana dashboard (top row is now five stats).
- `scripts/observability-check.sh` + CI job `observability`: boots the monitoring profile, places an order and
  requires its trace in Jaeger with spans from all four services (15 spans locally), every Prometheus target up
  and all 9 alert rules loaded, Grafana dashboard provisioned with healthy Prometheus and Jaeger datasources.
  `make observability-check`.
- Smoke test fix: the DLQ wait counted any pending dead letter, so a rerun against a used stack checked the stuck
  listing before the new order's own dead letter existed. It now waits for the order's own dead letter.

Test status: `go test -race ./...` passes: 96 top-level tests (118 incl. subtests); new TestDLQCtlStuck, in-flight
gauge assertions in TestDBCollector. golangci-lint v2.15: 0 issues. Locally (monitoring profile): smoke test and
observability check both pass.

## Run 6 — Dec 4, 10:40 PM (Phoenix), final polish

Done:
- Unit tests for the two packages that were only covered end to end:
  - `internal/inventory` (8 tests): reserve/reply causation, idempotency per order and per message, savepoint
    rollback of earlier lines on insufficient stock / unknown SKU (and a re-sent command keeps the recorded
    rejection), release exactly once, release-before-reserve tombstone, permanent errors, and 20 orders racing
    for two SKUs in opposite line order (never oversells; fails with `deadlock detected` if the SKU sort is removed).
  - `internal/dlq` (6 tests): recorder idempotent per stream sequence, replay publish + resolve with a fresh dedup
    id, publish failure leaves the row pending, undecodable bodies, discard/list/filter/limit/counts, and 8
    concurrent replays publish once (fails if `FOR UPDATE` is removed).
- README: CI badge, test table rows for inventory and the DLQ store.

Test status: `go test -race ./...` passes: 110 top-level tests (138 incl. subtests), 0 skipped (EOP_REQUIRE_DB=1).
golangci-lint v2.15: 0 issues. Only test and docs files changed, so the compose smoke and observability checks
were left to CI.

## Status

Slot finished (Dec 3-4). No further runs on this repo; the schedule moves on to hybrid-rag-search.

ALL TESTS PASSING

## Improvement — Dec 8, 3:20 AM (Phoenix): customer cancellation

Done:
- `saga.CancelRequested` (`order.cancel_requested`): a cancel in PENDING / RESERVED / PAID compensates the step in
  flight too (shares `inFlightUndo` with the timeout rule); COMPENSATING, CANCELLED and COMPLETED ignore it.
- `Store.Cancel` locks the order row (same lock as orchestrator and timeout scanner), applies the decision through
  `applyDecision`, records every request in history, traces an `order cancel` span in the order's trace with a
  link to the caller, and reports `accepted` / `already_cancelling` / `refused` (`ErrNotCancellable`).
- `POST /v1/orders/{id}/cancel` (202 / 200 / 409 / 404 / 400 / 422), `eop_order_cancel_requests_total{result}`,
  dashboard proxy route + "Cancel order" button, smoke test cancels the dead-lettered order through the dashboard
  and checks a completed order gets 409.
- Tests: saga table cases + `TestSagaCancelProperties` (5,000 interleavings); `TestCancel`, `TestCancelConcurrent`;
  e2e `TestCustomerCancelInPaid` / `InReserved` (step still retrying when the cancel lands), `TestCancelAPI`,
  `TestChaosWithCustomerCancels` (cancels land in every state). Dropping the shipment cancel from the PAID rule
  fails three of them.

Test status: `go test -race ./...` passes: 117 top-level tests (166 incl. subtests). golangci-lint v2.15: 0 issues.

Next ideas: Grafana panel for cancel requests; partial cancellation (one line of a multi-line order).

## Improvement — Dec 13, 1:20 PM (Phoenix): pipelined outbox relay

Done:
- The relay waited for every JetStream ack before sending the next message, so its drain rate was one message per
  broker round trip. `outbox.AsyncPublisher` + `messaging.Publisher.PublishAsync` (JetStream async publish,
  `WithPublishAsyncTimeout` 10s so a lost ack resolves) let `RelayBatch` keep up to `MaxInFlight` acks outstanding
  (`OUTBOX_MAX_IN_FLIGHT`, default 64). One connection, stored in send order, so commit order holds normally.
- Failure semantics: stop sending at the first failure (nack or send error), still collect everything in flight,
  mark the acked rows, record `last_error` on each failed row, leave unsent rows untouched; the failed row is retried
  first next batch. `MaxInFlight=1` (or a plain Publisher) keeps the strict sequential path. One producer span per
  message, ended with the broker's verdict.
- `BenchmarkRelayDrain` with `testutil.LatencyProxy` (TCP proxy adding RTT): 1 ms RTT 374 -> 13,900 msgs/s (37x),
  5 ms 143 -> 7,200 (50x), loopback 8,000 -> 36,400. README: drain-rate table, design decision (incl. why not NATS
  atomic batches), guarantee table, config row, test table.
- Tests: 5 pipelined relay tests (round-trip overlap + in-flight bound, nack mid-window, send error, strict mode,
  spans), real-JetStream ordering of a 500-row backlog, `TestPublishAsync`, config default/validation.

Test status: `go test -race ./...` passes: 124 top-level tests. golangci-lint v2.15: 0 issues.

Next ideas: Grafana panel for cancel requests; inbox retention (inbox tables grow forever).

## Improvement — Dec 19, 1:20 PM (Phoenix): inbox retention

Done:
- The inbox tables (one row per processed message per consumer) grew forever. `inbox.Pruner` deletes rows older
  than `INBOX_RETENTION` (default 14d, `0` = keep forever) every `INBOX_PRUNE_INTERVAL` (5m), oldest first, in
  batches of `INBOX_PRUNE_BATCH` (1000) per short transaction, under a per-schema `pg_try_advisory_xact_lock` so
  replicas take turns. Runs as a component in all four services.
- Safety: config refuses a retention shorter than the pipeline stream's max age (`messaging.PipelineMaxAge`, 7d),
  because the stream can redeliver anything it still holds; rows whose message has a pending dead letter for the
  same consumer are never pruned (a DLQ replay can arrive weeks later). Cutoff uses the database clock.
- Migration 0006: `processed_at` index on each inbox, partial index on pending dead letters by (message_id, consumer).
- Metrics: `eop_inbox_pruned_total{schema}`, scrape-time `eop_inbox_oldest_seconds{schema}`; alert
  `EOPInboxRetentionStalled` (oldest row > 15d for 1h) with a promtool test; two Grafana panels.
- Benchmark (README): 1M rows, 500k expired, pruned in 4.5 s (~110k rows/s); plan is an index scan + anti-join.
- Tests: 7 pruner tests (window, batches, pending-dead-letter guard, redelivery after prune, disabled, run loop,
  4 concurrent replicas) + lock-yield internal test, config bounds table, collector and hook assertions.

Test status: `go test -race ./...` passes: 133 top-level tests (182 incl. subtests). golangci-lint v2.15: 0 issues.
promtool: config + rule tests pass (10 rules).

Next ideas: Grafana panel for cancel requests; partition inbox by day at very high volume.

## Improvement — Dec 27, 3:20 AM (Phoenix): circuit breakers that hold messages

Done:
- `internal/breaker`: failure ratio over a sliding window, exponential open interval, FIFO single probes. `Acquire`
  blocks instead of rejecting; `Do` records a call; `Permit.Blamed` says a failure belongs to the outage. A nil breaker
  is always closed (`BREAKER_FAILURE_RATIO=0`).
- `consumer.Runner.Breaker`: workers wait while it is open; a blamed failure is `held` (requeued locally at the back of
  the shard, attempt not counted). `GuardedGateway` / `GuardedCarrier` classify declines etc. as healthy.
- Fixed on the way: messages queued in the runner behind slow ones for longer than `AckWait` were redelivered, and each
  redelivery used up an attempt. `keepAlive` now renews their ack deadline. Shard queues are unbounded in the runner and
  bounded by the server's `MaxAckPending`.
- Metrics `eop_breaker_state`, `eop_breaker_transitions_total`, outcome `held`; alert `EOPDependencyDown` with a promtool
  test (a breaker resting half-open for lack of traffic does not fire it); two Grafana panels; breaker state on
  `GET /admin/gateway` and as a dashboard pill; the smoke test rides out a gateway outage.
- Measured (README): 30 s outage at 5 orders/s: 121 dead letters -> 0, 703 failed gateway calls -> 13.

Test status: `go test -race ./...` passes: 148 top-level tests. golangci-lint: 0 issues. promtool: 11 rules pass.
Smoke test passes locally against the real binaries.

`TestChaosWithDeadlines` was suspected of being flaky; 18 runs under load all passed.

Next ideas: carry the saga deadline in `cmd.payment.charge` so a held charge that is already too late is refused
instead of charged and refunded; Grafana panel for cancel requests.

## Improvement — Jan 1, 3:20 AM (Phoenix): commands expire with the saga

Done:
- `Envelope.Deadline` (optional): `BuildCommands` puts the order's `deadline_at` on reserve, charge and schedule.
  Compensations and events never carry one.
- `consumer.Runner` drops a message past its deadline: acked, outcome `expired`, handler not run, no reply (the timeout
  scanner compensates the step for certain; a `payment.failed` reply could skip the refund of an unrecorded capture).
  A transient failure after the deadline is dropped too instead of retried or dead-lettered; permanent errors still are.
- Measured by `TestGatewayOutageLongerThanDeadline`: 11 of 12 customers charged and refunded -> 0.
- `Runner.Now` is the clock. The e2e tombstone tests run with participants' clocks an hour behind, so late commands
  still reach the tombstones; the chaos and long-outage tests run both ways.
- Grafana panel shows expired next to held; README section "Commands expire with the saga".

Test status: `go test -race ./...` passes: 154 top-level tests. golangci-lint: 0 issues.

Next ideas: Grafana panel for cancel requests; finish a replayed dead letter's status as "expired" in the dashboard.
