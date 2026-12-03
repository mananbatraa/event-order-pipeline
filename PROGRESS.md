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

## Next steps

1. Saga timeouts: a deadline scanner that compensates orders stuck in a non-terminal state (e.g. participant down, message discarded).
2. Prometheus metrics (outbox lag, consumer outcomes, saga transitions, DLQ size) + /metrics on every service.
3. Load generator / benchmark (orders/s end to end, p50/p99 order completion latency) with results in the README.
4. Per-order ordering in consumers under concurrency (worker pool keyed by order id) and a benchmark of the gain.
5. OpenTelemetry trace propagation through envelope headers (optional).
6. Final run: polish, README results tables.
