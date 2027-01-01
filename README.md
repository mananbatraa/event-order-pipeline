# event-order-pipeline

[![CI](https://github.com/mananbatraa/event-order-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/mananbatraa/event-order-pipeline/actions/workflows/ci.yml)

An event-driven order pipeline in Go that shows the patterns real payment and commerce backends rely on to stay
correct when the network, the broker and third parties misbehave:

- **Transactional outbox** in Postgres, relayed to **NATS JetStream** (LISTEN/NOTIFY wake-ups, ordered, single active relay)
- **Idempotent consumers** through a per-service **inbox** table, plus broker-side de-duplication
- **Retries with exponential backoff and jitter**, then a **dead-letter queue** with a **replay tool** (`dlqctl`) and dashboard buttons
- **Circuit breakers that hold instead of reject**: while the payment gateway or carrier is down, its messages wait
  without using up their attempts and resume by themselves. A 30 s outage at 5 orders/s dead-lettered 121 orders
  before and none now ([details](#third-party-outages))
- An **orchestrated saga** with **compensations**: release stock, refund payment, cancel shipment
- **Saga deadlines**: a timeout scanner compensates orders stuck on a slow or dead participant, and compensations
  leave **tombstones** so a late command (still retrying, or replayed from the DLQ) cannot take money or stock
  for an order that was already cancelled
- **Commands that expire**: each forward command carries the saga's deadline, so a participant drops work the saga has
  already given up on. After an outage longer than the deadline, 11 of 12 waiting customers used to be charged and
  refunded; now none is charged ([details](#commands-expire-with-the-saga))
- **Customer cancellation** at any point before completion (`POST /v1/orders/{id}/cancel`): the saga stops mid-flight
  and compensates exactly what may have happened, racing safely against the step still in flight
- **Order-keyed consumer workers**: parallel across orders, strictly ordered within one order (4.3x throughput)
- **OpenTelemetry tracing: one trace per order** across all four services, carried through the outbox rows,
  NATS headers and the saga timeout scanner, exported over OTLP to **Jaeger**
- **Prometheus metrics** on every service, a provisioned **Grafana dashboard**, **alert rules with promtool unit
  tests**, and a **load generator** with benchmark results below
- A **web dashboard** showing live order states, per-order saga timelines and the DLQ
- Tests against **real Postgres and an embedded JetStream server**, including **chaos tests** where every message is
  delivered twice, the payment gateway and carrier fail 30% of the time, and deadlines fire while messages are
  still being retried

![Dashboard](docs/dashboard.png)

*A payment gateway outage with the circuit breaker turned off: ten charges failed 5 times each and sit in the DLQ. The stuck-orders panel lists every
order that is overdue, has timed out, or has not moved for 30 s, with the dead letters holding it up, one click
from replay.*

## Architecture

```mermaid
flowchart LR
    client([Client]) -->|POST /v1/orders| OS

    subgraph OS[order-service]
        API[HTTP API] --> ODB[(orders schema<br/>orders + outbox + inbox)]
        SAGA[Saga orchestrator] --> ODB
        TO[Timeout scanner] --> ODB
        ORELAY[Outbox relay]
    end

    subgraph JS[NATS JetStream]
        PIPE[[PIPELINE stream<br/>cmd.> evt.>]]
        DLQS[[DLQ stream<br/>dlq.>]]
    end

    ODB -.-> ORELAY --> PIPE
    PIPE -->|cmd.inventory.*| INV[inventory-service]
    PIPE -->|cmd.payment.*| PAY[payment-service]
    PIPE -->|cmd.shipping.*| SHIP[shipping-service]
    INV & PAY & SHIP -->|evt.* via own outbox| PIPE
    PIPE -->|evt.inventory/payment/shipping| SAGA
    PAY <-->|idempotent| GW{{Payment gateway}}
    SHIP <-->|idempotent| CAR{{Carrier API}}

    INV & PAY & SHIP & SAGA -.->|after N attempts| DLQS
    DLQS --> DASH[dashboard<br/>DLQ recorder]
    DASH -->|replay| PIPE
    DASH -->|reads orders via API| API
    PROM[(Prometheus<br/>alert rules)] -.->|scrapes /metrics| OS & INV & PAY & SHIP & DASH
    OS & INV & PAY & SHIP & DASH -.->|OTLP spans| JAEGER[(Jaeger)]
    GRAF[Grafana] -.-> PROM & JAEGER
```

Every service owns one Postgres schema (`orders`, `inventory`, `payments`, `shipping`, `ops`) and never touches
another service's tables. Every state change and the messages it produces commit in **one local transaction**;
there are no distributed transactions anywhere.

### The saga

```mermaid
stateDiagram-v2
    [*] --> PENDING: order placed / reserve stock
    PENDING --> RESERVED: inventory.reserved / charge
    PENDING --> CANCELLED: inventory.rejected
    RESERVED --> PAID: payment.succeeded / book shipment
    RESERVED --> COMPENSATING: payment.failed / release stock
    PAID --> COMPLETED: shipping.scheduled
    PAID --> COMPENSATING: shipping.failed / refund + release
    PENDING --> COMPENSATING: deadline / release
    RESERVED --> COMPENSATING: deadline / refund + release
    PAID --> COMPENSATING: deadline / cancel shipment + refund + release
    PENDING --> COMPENSATING: customer cancel / release
    RESERVED --> COMPENSATING: customer cancel / refund + release
    PAID --> COMPENSATING: customer cancel / cancel shipment + refund + release
    COMPENSATING --> COMPENSATING: deadline / re-send outstanding
    COMPENSATING --> CANCELLED: all compensations confirmed
    COMPLETED --> [*]
    CANCELLED --> [*]
```

The state machine (`internal/saga`) is pure: `Apply(state, event) -> (next state, commands)`. The orchestrator
locks the order row, applies the event, writes the new state, a history entry and the resulting commands to the
outbox, and records the event in its inbox, all in one transaction. Events that do not fit the current state
(a late reply, a replayed message) are recorded in the order's history as `ignored` and change nothing.

### Deadlines and late commands

A saga that waits forever on a participant is an outage that never pages anyone: stock stays reserved and the
customer never hears back. Every non-terminal order therefore carries a `deadline_at`
(`SAGA_STEP_TIMEOUT`, default 60s, per forward step; `SAGA_COMPENSATION_TIMEOUT`, default 30s, while
compensating). The order service's timeout scanner claims expired orders with `FOR UPDATE SKIP LOCKED` (safe with
several replicas; the orchestrator locks the same row, so a timeout and a reply never interleave) and applies a
`saga.timeout` event through the same code path as participant replies.

Giving up is the easy part. The hard part is that the step being waited for **may still happen**: its command may
be in a retry backoff, or parked in the DLQ and replayed by an operator an hour later. So a timeout compensates the
step it was waiting for too, and every compensation that finds nothing to undo records that it ran:

| Late command | Compensation that ran first | What the participant does |
| --- | --- | --- |
| `cmd.inventory.reserve` | release found no reservation, stored a `released` tombstone | replies `inventory.rejected` (`order_cancelled`); no stock taken |
| `cmd.payment.charge` | refund found no payment: **voided** the charge at the gateway (like cancelling a payment intent) and stored a `voided` tombstone | the gateway declines the key, the service replies `payment.failed`; no money taken. If the gateway had already captured (the service crashed before recording it), the void reports the capture and the refund returns it |
| `cmd.shipping.schedule` | cancel found no shipment: cancelled the carrier key, stored a `cancelled` tombstone | replies `shipping.failed`; nothing booked |

The saga ignores those late replies because the order is already compensating or cancelled. A compensation can
never be abandoned, so a stuck `COMPENSATING` order re-sends its outstanding (idempotent) compensations at each
deadline until they are confirmed. `TestSagaTimeoutProperties` checks this against 5,000 randomized
interleavings, and `TestChaosWithDeadlines` against the real pipeline.

### Commands expire with the saga

Tombstones make a late command harmless, but only once the compensation has arrived. When the gateway comes back after
an outage that outlasted the deadline, the held charge is ahead of its refund in the queue, so the customer would be
charged and refunded for an order that was already given up on. So `cmd.inventory.reserve`, `cmd.payment.charge` and
`cmd.shipping.schedule` carry the order's `deadline_at` in their envelope (`deadline`), and the consumer runner drops
them once it has passed:

- **The handler does not run and no reply is sent.** An earlier attempt may have captured the money and crashed before
  recording it, so answering `payment.failed` could make the saga skip the refund. Staying silent is safe because the
  deadline is the one on the order row: the timeout scanner is certain to compensate the step, done or not.
- **A failure after the deadline is not retried or dead-lettered**, since a replay could do nothing with it. Permanent
  errors still go to the DLQ. Replaying an older dead letter after its deadline drops it the same way.
- **Expired messages do not delay the rest** when a circuit breaker starts probing: they hand their probe to the next
  message without calling the third party.
- **Compensations and events never expire.** Dropping a refund for being late would keep the money.
- **Correctness does not depend on clocks.** A participant whose clock runs behind handles the command and the tombstones
  and refunds apply as before; the deadline tests run both ways. One that runs ahead gives up early, and the order is
  cancelled at its deadline, so keep clock skew well below `SAGA_STEP_TIMEOUT`.

Dropped commands are counted as `eop_consumer_messages_total{outcome="expired"}`. `TestGatewayOutageLongerThanDeadline`
measures the effect with 12 orders waiting on a dead gateway: 11 charged and refunded when deadlines are ignored, 0 with them.

### Customer cancellation

`POST /v1/orders/{id}/cancel` (optional body `{"reason": "..."}`) lets a customer back out until the order ships.
It is the same problem as a deadline, started by a person instead of a clock: the step in flight may still
complete after the saga gives up. So the API applies an `order.cancel_requested` event through the same pure state
machine, and a cancel in `PENDING`, `RESERVED` or `PAID` compensates the step being waited for too, exactly like a
timeout. The tombstones above make the late command lose, whichever of it and its compensation a participant
handles first.

| Order is | Response | What happens |
| --- | --- | --- |
| `PENDING`, `RESERVED`, `PAID` | `202 Accepted`, order now `COMPENSATING` | compensations enqueued in the same transaction as the state change; ends `CANCELLED` with reason `cancelled by customer[: reason]` |
| `COMPENSATING`, `CANCELLED` | `200`, unchanged | already on its way out; the original failure reason is kept and nothing is re-sent |
| `COMPLETED` | `409` | it shipped; a return is a different workflow |

The request locks the order row like the orchestrator and the timeout scanner do, so a cancel never interleaves
with a participant reply, and concurrent cancels of one order accept exactly one (`TestCancelConcurrent`). Every
request, accepted or not, goes into the order's history; the decision is an `order cancel` span inside the order's
own trace with a link to the customer's request; `eop_order_cancel_requests_total{result}` counts the outcomes. The
dashboard's order timeline has a **Cancel order** button. `TestSagaCancelProperties` checks 5,000 randomized
interleavings of cancels, timeouts, delayed commands and late replies, and `TestChaosWithCustomerCancels` cancels
half of 60 chaos orders at random moments in the real pipeline: every accepted cancel ends `CANCELLED` holding no
stock, money or shipment, and only completed orders refuse one.

### Third-party outages

Retries are for blips. When the payment gateway is down for minutes, retrying every message on its own burns through
the attempts of each one, hammers a provider that is trying to recover, and leaves an operator to replay a DLQ full
of perfectly good orders. So the payment and shipping services put a circuit breaker (`internal/breaker`) around
their third party. Unlike a request/response service, a consumer never has to fail fast: it can simply keep the
message.

```mermaid
stateDiagram-v2
    Closed --> Open: at least 50% of the last 20 calls failed (10 or more seen)
    Open --> HalfOpen: after 1 s, doubling up to 30 s
    HalfOpen --> Open: the probe failed
    HalfOpen --> Closed: 2 probes succeeded
```

- **While it is open, consumer workers wait before taking the next message.** Messages already fetched keep their
  JetStream ack deadline alive, so waiting causes no redeliveries. The rest stay in the stream.
- **A failure caused by the outage is not counted.** If a call fails and the breaker is not closed, the message goes to
  the back of its worker's queue with its attempt count unchanged. Only the failures that lead up to the breaker opening
  count: at most 9 per replica with the defaults, so a sustained outage dead-letters at most one message each (that takes 5).
- **Probes are real messages, one at a time, first come first served.** A message that can never succeed fails its probe and goes to
  the back, so it cannot keep the breaker open while healthy messages wait. Once the breaker is closed it is an
  ordinary failing message again and ends in the DLQ.
- **Only outages count as failures.** A declined card or an unserviceable country is an answer from a healthy provider.
  Timeouts count; calls cancelled by our own shutdown do not. Results of calls that started before the breaker last
  changed state are ignored.

![Dashboard during an outage](docs/outage.png)

*The gateway is down and 20 orders were just placed: the charges wait on hold, and none is dead-lettered.*

Two limits to know about. Saga deadlines keep running, so an outage longer than `SAGA_STEP_TIMEOUT` still cancels the
orders waiting on it; their held charges [expire](#commands-expire-with-the-saga) instead of going through. And each replica has its own breaker, so with N replicas a provider sees up to
N probes at a time.

### Message flow and delivery guarantees

| Hop | Mechanism | Guarantee |
| --- | --- | --- |
| state change → outbox | same Postgres transaction | a message exists iff its state change committed |
| outbox → JetStream | relay holds a `pg_try_advisory_lock`, publishes in id order with up to 64 acks in flight on one connection, marks acked rows published | at-least-once, in commit order per service (a failed publish can be overtaken by at most 63 messages already in flight; `OUTBOX_MAX_IN_FLIGHT=1` makes it strict) |
| relay crash after publish, before marking | `Nats-Msg-Id` = envelope id, 10 min dedup window | broker drops the re-publish |
| JetStream → consumer | durable pull consumer, explicit ack | at-least-once |
| consumer side effects | `(consumer, message_id)` inbox row in the same transaction as the effects | effectively once |
| inbox retention | rows older than `INBOX_RETENTION` (14d, never less than the stream's 7d max age) pruned in batches; rows with a pending dead letter kept | a message the stream can still redeliver is always remembered |
| external calls (gateway, carrier) | idempotency key = order id | a retried call returns the first result |

## Quick start

```bash
docker compose up -d --build     # Postgres, NATS, 4 services, dashboard
open http://localhost:8090       # dashboard
./scripts/smoke.sh               # one order down every saga path + one into the DLQ, checks /metrics
make up-observability             # + Prometheus :9090, Grafana :3000, Jaeger :16686, tracing on
go run ./cmd/loadgen -n 2000 -c 32          # load test: throughput and end-to-end latency
```

Place an order directly:

```bash
curl -s localhost:8080/v1/orders -H 'Content-Type: application/json' -H 'Idempotency-Key: checkout-1' -d '{
  "customer_id": "cust-1", "currency": "USD", "ship_country": "US", "payment_token": "tok_visa",
  "items": [{"sku": "SKU-MOUSE", "quantity": 2, "unit_price_cents": 2500}]
}'
curl -s localhost:8080/v1/orders/<id> | jq '.status, .history'
```

Test inputs that drive each path: `payment_token` `tok_declined` / `tok_insufficient_funds` (decline, stock released),
`tok_gateway_down` (transient failure until it lands in the DLQ), `ship_country` `AQ` (no carrier: refund + release),
SKU `SKU-RARE` with quantity > 1 (out of stock) or an unknown SKU (rejected).

### Dead-letter queue

A message that fails `CONSUMER_MAX_ATTEMPTS` times (or fails with a permanent error, cannot be decoded, or panics
the handler) is copied to `dlq.<consumer>` with headers naming the original subject, the error and the attempt
count, then acked. The dashboard's recorder stores it in `ops.dead_letters`. Replay it from the dashboard or:

```bash
docker compose exec dashboard dlqctl list
docker compose exec dashboard dlqctl show 1
docker compose exec dashboard dlqctl replay 1            # or: replay -all -consumer payment
docker compose exec dashboard dlqctl discard 2
```

Replay republishes the original envelope unchanged (same id, so the consumer's inbox still protects against a
double effect) under a new broker dedup id (`<id>:replay:<n>`). To see the whole loop, drag the dashboard's
"payment gateway failure rate" slider to 100%, place one order (several would trip the
[circuit breaker](#third-party-outages) and wait instead), wait for it to dead-letter, set the slider back to 0%,
and press Replay: the order continues from `RESERVED` to `COMPLETED`.

### Stuck orders

`GET /v1/orders/stuck` lists non-terminal orders that need a look, most urgent first: **overdue** (deadline passed,
longest overdue first), **timed out** (a deadline already fired, so the order is compensating) and **no progress**
(no transition for `min_age`, default 30 s). Each carries `stuck_reason`, `stuck_for_seconds` and
`overdue_seconds`, measured on the database clock like the timeout scanner. The dashboard's panel joins every
stuck order with its pending dead letters (dead letters expose the `order_id` from their envelope), which is
usually the answer to "why", and offers Replay right there. The same view from a terminal:

```console
$ docker compose exec dashboard dlqctl stuck -min-age 10s
ORDER                                 STATUS    REASON       IN STATE  OVERDUE  TIMEOUTS  DEAD LETTERS
73f180e4-0bf6-43b4-b551-41c6266cbb4b  RESERVED  no_progress  6s        -        0         1 (payment)
$ docker compose exec dashboard dlqctl replay 1
```

### HTTP API (order-service)

| Method | Path | Notes |
| --- | --- | --- |
| `POST` | `/v1/orders` | `Idempotency-Key` header optional; a retry returns `200` with the original order and `Idempotent-Replayed: true`; the same key with a different body is `409` |
| `GET` | `/v1/orders/{id}` | order, items and saga history |
| `POST` | `/v1/orders/{id}/cancel` | optional `{"reason": "..."}` (at most 200 characters); `202` accepted and compensating, `200` already cancelling or cancelled, `409` completed ([details](#customer-cancellation)) |
| `GET` | `/v1/orders?status=&limit=` | newest first |
| `GET` | `/v1/orders/stuck?min_age=30s&limit=20` | overdue, timed-out and idle non-terminal orders, most urgent first |
| `GET` | `/v1/stats` | order counts by status |
| `GET` | `/healthz`, `/readyz` | liveness; readiness checks Postgres and NATS (every service) |

Validation errors are `422` with every problem listed in `details`.

## Configuration

All services read environment variables:

| Variable | Default | Meaning |
| --- | --- | --- |
| `DATABASE_URL` | required | Postgres connection string |
| `NATS_URL` | `nats://127.0.0.1:4222` | NATS server |
| `HTTP_ADDR` | per service (`:8080`–`:8083`, `:8090`) | listen address |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` (JSON logs) |
| `CONSUMER_MAX_ATTEMPTS` | `5` | deliveries before dead-lettering |
| `CONSUMER_BACKOFF_BASE` / `CONSUMER_BACKOFF_MAX` | `500ms` / `30s` | exponential backoff with equal jitter |
| `HANDLER_TIMEOUT` | `10s` | per-message handler deadline |
| `OUTBOX_BATCH_SIZE` / `OUTBOX_POLL_INTERVAL` | `100` / `1s` | relay batch size; fallback poll when no NOTIFY arrives |
| `OUTBOX_RETENTION` | `24h` | how long published outbox rows are kept |
| `INBOX_RETENTION` | `336h` (14d) | how long processed-message (inbox) rows are kept; `0` keeps them forever; anything else must be at least the pipeline stream's max age (`168h`), or startup fails |
| `INBOX_PRUNE_INTERVAL` / `INBOX_PRUNE_BATCH` | `5m` / `1000` | how often the inbox pruner runs; rows deleted per transaction |
| `OUTBOX_MAX_IN_FLIGHT` | `64` | relay publishes awaiting their JetStream ack at once; `1` = one message per round trip, strict order across failures |
| `BREAKER_FAILURE_RATIO` | `0.5` | payment and shipping: share of failed calls that opens the third party's circuit breaker; `0` disables it |
| `BREAKER_WINDOW` / `BREAKER_MIN_CALLS` | `20` / `10` | recent calls the ratio is computed over; calls needed before it may open |
| `BREAKER_OPEN_MIN` / `BREAKER_OPEN_MAX` | `1s` / `30s` | wait before the first probe; upper bound as it doubles after each failed probe |
| `CONSUMER_WORKERS` | `8` | concurrent handlers per consumer, sharded by order id |
| `DB_MAX_CONNS` | `20` | Postgres pool size per service |
| `SAGA_STEP_TIMEOUT` | `60s` | order-service: how long a forward step may wait before the saga compensates |
| `SAGA_COMPENSATION_TIMEOUT` | `30s` | order-service: how long before outstanding compensations are re-sent |
| `SAGA_SCAN_INTERVAL` | `1s` | order-service: how often the timeout scanner runs |
| `PAYMENT_GATEWAY_FAILURE_RATE` | `0` (compose: `0.1`) | simulated transient gateway failures |
| `PAYMENT_LIMIT_CENTS` | `500000` | charges above this are declined |
| `CARRIER_FAILURE_RATE` | `0` (compose: `0.1`) | simulated transient carrier failures |
| `UNSERVICEABLE_COUNTRIES` | `AQ` | countries no carrier serves |
| `ORDER_SERVICE_URL`, `PAYMENT_SERVICE_URL` | localhost | dashboard upstreams |
| `TRACE_UI_URL` | empty | dashboard: Jaeger UI base URL; order timelines link to their trace |
| `OTEL_EXPORTER_OTLP_ENDPOINT` (or `..._TRACES_ENDPOINT`) | empty | OTLP/HTTP collector, e.g. `http://jaeger:4318`; empty = no export, context still propagated |
| `OTEL_TRACES_SAMPLER_ARG` | `1` | fraction of new orders traced (parent-based: an order is traced whole or not at all) |

Every service migrates the database on startup under an advisory lock, and creates the JetStream streams if they
are missing, so the start order does not matter.

## Observability

Every service serves `GET /metrics` (Prometheus format). Counters and histograms are updated where things happen,
and saga metrics only after the transaction commits, so a retried attempt is never counted twice. State that lives
in Postgres is read at scrape time, so it survives restarts and is correct with several replicas.

| Metric | Type | Meaning |
| --- | --- | --- |
| `eop_consumer_messages_total{consumer,subject,outcome}` | counter | deliveries acked, retried, held (dependency down, not counted as an attempt), expired (deadline passed, dropped) or dead-lettered |
| `eop_breaker_state{dependency}`, `eop_breaker_transitions_total{dependency,to}` | gauge, counter | circuit breaker of the payment gateway / carrier: 0 closed, 1 half-open, 2 open |
| `eop_consumer_handle_seconds{consumer,outcome}` | histogram | time per delivery |
| `eop_outbox_published_total{schema}` | counter | rows relayed to JetStream |
| `eop_outbox_pending{schema}`, `eop_outbox_oldest_pending_seconds{schema}` | gauge (scrape-time) | relay backlog and lag |
| `eop_inbox_pruned_total{schema}`, `eop_inbox_oldest_seconds{schema}` | counter, gauge (scrape-time) | inbox rows deleted by retention; age of the oldest one left (levels off at `INBOX_RETENTION`) |
| `eop_orders_placed_total`, `eop_orders{status}` | counter, gauge | orders accepted; orders per saga state |
| `eop_saga_transitions_total{from,to,event}` | counter | every committed transition |
| `eop_order_cancel_requests_total{result}` | counter | customer cancels: `accepted`, `already_cancelling`, `refused` |
| `eop_saga_timeouts_total{status}`, `eop_orders_overdue` | counter, gauge | deadlines that passed; expired orders not yet handled |
| `eop_orders_oldest_inflight_seconds` | gauge (scrape-time) | age of the oldest order not yet COMPLETED or CANCELLED |
| `eop_order_duration_seconds{outcome}` | histogram | placement to COMPLETED / CANCELLED |
| `eop_dead_letters{status}` | gauge (scrape-time) | DLQ pending / replayed / discarded |
| `eop_http_requests_total{route,code}`, `eop_http_request_seconds{route}` | counter, histogram | by ServeMux pattern, so ids do not explode cardinality |

[`deploy/prometheus/alerts.yml`](deploy/prometheus/alerts.yml) has eleven alerts (service down, a third party down, outbox lag over 30s,
pending dead letters, overdue orders, an order in flight for over 10 minutes, saga timeouts, consumer retry ratio over 25%, p99 order latency over 10s,
metrics database errors, an inbox row older than 15 days because the pruner stalled). [`alerts_test.yml`](deploy/prometheus/alerts_test.yml) unit-tests each one with
`promtool test rules` in CI, and a Go test fails if an alert reads a metric no service exports.

Deadlines finish every order within minutes, even through compensation, so `EOPOrderStuckInFlight` catches what
they cannot: an order parked behind a dead-lettered message that needs an operator. Its runbook points at
`dlqctl stuck`.

### Tracing: one order, one trace

The interesting part of tracing an event-driven system is that the work is asynchronous twice over: a message is
written to the outbox inside a business transaction and only published later by the relay, then handled later still
by a consumer. The trace context has to survive both hops.

```mermaid
sequenceDiagram
    participant C as Client
    participant API as order API
    participant DB as outbox row
    participant R as relay
    participant N as NATS
    participant P as participant
    C->>API: POST /v1/orders (server span)
    API->>DB: INSERT ... headers = {traceparent}
    Note over DB: same transaction as the order
    R->>DB: SELECT unpublished
    R->>N: publish span (child of the API span),<br/>its own traceparent in the NATS headers
    N->>P: process span (child of publish)
    P->>DB: handler enqueues its reply with the process span's context
```

- `outbox.Enqueue` stores the caller's W3C `traceparent` in the outbox row's `headers` column, so it commits (or
  rolls back) with the business data.
- The relay starts a **producer span** per row, parented to that stored context, and publishes with the producer
  span's own context in the NATS headers.
- The consumer runner starts a **consumer span** from the message headers; the handler runs inside it, so whatever
  it enqueues continues the chain. Attempts, outcome (acked / retried / dead-lettered), order id and stream sequence
  are span attributes, and logs carry `trace_id`.
- The order row keeps the placing request's context, so a **saga timeout** fired by the background scanner (no
  incoming message to continue) still joins the order's trace, with the compensations it sends under it.
- A **DLQ replay** joins the order's trace too. The dead letter keeps the failed message's trace context; the replay
  opens a `dlq replay` producer span parented to it, **links** the operator request that pressed Replay, and
  publishes its own context, so the retried handler and the rest of the saga hang under the replay. (NATS hands
  headers back as `Traceparent`; `tracing.CanonicalHeaders` restores the key the W3C propagator looks up. Before
  that fix a replay silently started a new, orphaned trace, which `TestDLQReplayJoinsOrderTrace` now catches.)
- Sampling is parent-based on a trace-id ratio, so an order is traced end to end or not at all.

`TestOrderSagaIsOneTrace` places an order through the traced API and asserts that every publish and process span of
all four services shares the order's trace id with exactly one root and no orphan parents;
`TestTimeoutJoinsOrderTrace` does the same for a timed-out order. The dashboard shows each order's trace id and,
with `TRACE_UI_URL` set, links to it in Jaeger.

![Jaeger trace of a cancelled order](docs/jaeger-trace.png)

*One order to AQ (no carrier): reserve, charge, the shipping failure, then refund and release, across four services.*

![Jaeger trace of a replayed order](docs/jaeger-replay.png)

*A charge fails five times during a gateway outage (red), sits in the DLQ for 57 s, and is replayed from the
dashboard: the `dlq replay` span (with a link to the operator's request) continues the same trace to completion.*

### Grafana

`make up-observability` provisions Prometheus and Jaeger datasources and the
[pipeline dashboard](deploy/grafana/dashboards/pipeline.json): throughput and end-to-end latency percentiles,
the oldest in-flight order, orders by saga state, transitions, timeouts and compensations, consumer outcomes, handler latency and retry ratio,
outbox throughput, backlog and lag, dead letters, circuit breaker state and held messages, inbox retention (oldest row, rows pruned), and HTTP rate and latency by route. A Go test checks the dashboard
JSON, its datasource ids, and that every query uses a metric the services export.

![Grafana dashboard under load](docs/grafana.png)

*40 orders/s plus a stream of orders that fail shipping and compensate, with 10% simulated gateway and carrier failures.*

## Benchmarks

`cmd/loadgen` places orders concurrently and measures end-to-end latency from each order's own timestamps
(`created_at` to the terminal transition), so polling does not distort it. Setup: the whole compose stack
(Postgres, NATS, five services) plus the load generator on one 4-vCPU sandbox VM, simulated gateway latency 20 ms
per call, failure rates 0 unless stated.

| Run | Consumer workers | Saga throughput | End-to-end p50 / p95 / p99 |
| --- | --- | --- | --- |
| 1,000 orders as fast as the API accepts them (900-1,100/s) | 1 | 41 orders/s | 12.3 s / 22.3 s / 23.2 s |
| same | **8** | **177 orders/s** | 2.7 s / 4.3 s / 4.5 s |
| 2,000 orders, burst | 8 | 155 orders/s | 7.3 s / 10.4 s / 10.5 s |
| 2,000 orders, burst | 16 | 149 orders/s | 6.7 s / 10.5 s / 10.9 s |
| 2,000 orders, burst, 10% transient gateway and carrier failures | 8 | 111 orders/s | 7.9 s / 11.1 s / 11.3 s |
| steady 100 orders/s for 15 s | 8 | 99 orders/s | **36 ms / 55 ms / 73 ms** |
| steady 30 orders/s for 20 s | 1 | 30 orders/s | 34 ms / 40 ms / 46 ms |

What the numbers say:

- With one handler per consumer, the payment service is the bottleneck: each charge waits 20 ms on the gateway,
  so one consumer tops out near 45 orders/s. Sharding by order id lets eight charges wait at once and lifts
  throughput 4.3x without giving up per-order ordering.
- Beyond 8 workers nothing improves: the box is CPU-bound (load average 5 on 4 vCPUs, with Postgres, NATS, five
  services and the load generator sharing it). On separate machines the next limit would be the hot
  `SKU-STICKER` stock row and the orders-table writes.
- Burst latency is queueing: the API accepts orders 5x faster than the saga finishes them. Below saturation an
  order completes three saga steps (six messages, six transactions, two outbox hops each) in about 36 ms, most of
  it the two 20 ms external calls.
- Transient failures cost throughput (retries with backoff) but no orders: all 2,000 completed.

### Tracing overhead

Same setup, failure rates 0, five runs back to back alternating tracing off (no exporter; context still
propagates), every trace exported to Jaeger, and 10% sampled. Jaeger ran on the same 4 vCPUs.

| Tracing | Saturated throughput (1,000 orders) | Steady 100 orders/s: end-to-end p50 / p95 / p99 | `POST /v1/orders` p50 |
| --- | --- | --- | --- |
| off (run 1) | 135 orders/s | 37.2 ms / 55.8 ms / 68.7 ms | 2.5 ms |
| 100% sampled (run 2) | 133 orders/s | 39.6 ms / 60.4 ms / 74.6 ms | 2.8 ms |
| 10% sampled (run 3) | 136 orders/s | 37.1 ms / 56.0 ms / 70.5 ms | 2.3 ms |
| off (run 4) | 175 orders/s | 33.9 ms / 52.7 ms / 67.2 ms | 2.0 ms |
| 100% sampled (run 5) | 191 orders/s | 32.4 ms / 46.4 ms / 56.3 ms | 2.0 ms |

The overhead is below the run-to-run noise of a shared VM: the two untraced runs differ by more (135 vs 175 orders/s)
than traced and untraced runs do. About 18 spans per order, batched by the SDK and exported off the hot path, cost
little next to six Postgres transactions and two 20 ms external calls. 10% sampling is still the sensible
production default because the cost that grows is Jaeger's storage, not the services' CPU.

Note that `docker compose up` defaults the demo's gateway and carrier failure rates to 10%, so a plain run shows a
p95 near 500 ms: that is the retry backoff, visible in the order timelines. Set `PAYMENT_GATEWAY_FAILURE_RATE=0
CARRIER_FAILURE_RATE=0` to reproduce the numbers above.

Reproduce: `docker compose up -d --build`, then `CONSUMER_WORKERS=1 docker compose up -d` to compare, and
`go run ./cmd/loadgen -n 1000 -c 32` (add `-rate 100` for a steady load, `-json` for machine-readable output).

### Gateway outage

Two copies of the services side by side (local Postgres 16 and NATS), 175 orders at 5 per second, gateway failing every call for 30 s
in the middle, default settings:

| | Breaker off (`BREAKER_FAILURE_RATIO=0`) | Breaker on |
| --- | --- | --- |
| Orders dead-lettered, waiting for an operator | 121 | **0** |
| Orders completed 10 s after the gateway came back | 54 of 175 | **175 of 175** |
| Failed calls sent to the gateway | 703 | **13** |
| Slowest order | needs a manual replay | 32.4 s |

The breaker opened within 2 s of the first failure and probed after 1, 2, 4, 8 and 16 s. How long orders wait after a recovery depends on
where in that schedule it falls: at worst `BREAKER_OPEN_MAX` (30 s).

### Inbox pruning

One million inbox rows spread over 28 days, local Postgres 16, `INBOX_RETENTION=336h`, batch 1,000: the pruner
deleted the 500,001 expired rows in 4.5 s (about 110,000 rows/s, roughly 9 ms per batch transaction), and the
planner walks the `processed_at` index with an anti-join on the pending-dead-letter index, so a batch never scans
the table. The scrape-time `eop_inbox_oldest_seconds` query is one index probe (3 ms on the same table).

### Outbox relay drain rate

How fast the relay empties a backlog (say, after a broker outage), from `BenchmarkRelayDrain`: 2,000 committed
rows, real Postgres and JetStream, 500 rows per batch, with a TCP proxy adding the given round-trip time between
the relay and NATS. The proxy's timers add roughly another millisecond per round trip, so absolute numbers at
1 ms and 5 ms are pessimistic; the ratios are the point.

| Added RTT | 1 in flight (before) | 64 in flight (default) | 256 in flight |
| --- | --- | --- | --- |
| none (loopback) | 8,000 msgs/s | 36,400 msgs/s (4.5x) | 40,400 msgs/s |
| 1 ms | 374 msgs/s | 13,900 msgs/s (37x) | 29,400 msgs/s |
| 5 ms | 143 msgs/s | 7,200 msgs/s (50x) | 21,300 msgs/s |

Before, the relay was bound by the round trip, not by Postgres or NATS: a broker in another availability zone
would have capped every service's outbox at a few hundred messages per second, so a backlog of 100,000 rows built
up during an outage would take minutes to drain while new orders queued behind it. Raise `OUTBOX_MAX_IN_FLIGHT`
on high-latency links. Reproduce: `go test -run '^$' -bench RelayDrain -benchtime 3x ./internal/outbox/`
(needs `TEST_DATABASE_URL`).

## Design decisions

- **Orchestration over choreography.** With three participants and two compensation paths, a single state machine
  that owns the order's progress is easier to reason about, test exhaustively and show on a dashboard than rules
  spread across services. Participants stay simple: command in, event out.
- **NATS JetStream over Kafka.** Per-message acks, `NakWithDelay` for backoff, built-in publish de-duplication and an
  embeddable server (so integration tests need no containers) fit a work-queue style pipeline. Kafka's partitioned
  log would add ordering per key but force retry topics for backoff.
- **One active relay per schema.** Parallel `SKIP LOCKED` relays would publish faster but out of commit order. The
  relay holds a session advisory lock; standbys take over within one poll interval if it dies.
- **Pipelined relay publishes.** Waiting for each JetStream ack before sending the next message caps the relay at
  one message per broker round trip (about 370 messages/s over a 1 ms link). The relay instead keeps up to
  `OUTBOX_MAX_IN_FLIGHT` publishes in flight on its single connection, which JetStream stores in send order, so
  the normal case keeps commit order at 37x the drain rate over that link. The cost is at failure time: once a publish fails the
  relay stops sending, but messages already in flight behind it may be stored first. The relay marks those (they
  are in the stream) and retries the failed one first in the next batch, so at most 63 messages can overtake it.
  That is safe here because a message overtaken this way belongs to a different order or is an idempotent
  compensation; set `OUTBOX_MAX_IN_FLIGHT=1` for the old strict "stop at the first failure" behaviour. NATS 2.12's
  atomic batch publish was considered and rejected: NATS rejects a whole batch that contains a duplicate message, and
  re-publishing already stored rows is exactly the crash-after-publish case, so the relay could wedge.
- **Inbox, not just broker dedup.** The broker's window is minutes long and only covers re-publishes. Redeliveries
  after a crash, replays from the DLQ and duplicate publishes outside the window all reach the handler; the inbox row
  in the handler's own transaction is what makes them harmless. The chaos test publishes every message twice under
  different broker ids to prove it.
- **Bounded inbox, without giving up idempotency.** Every processed message leaves an inbox row, so without
  retention the inbox grows by one row per message forever. Deleting a row is only safe once no duplicate of its
  message can still arrive, so the window is tied to where duplicates come from: JetStream can redeliver a message
  only while the stream holds it (7 days), so `INBOX_RETENTION` must be at least that and config refuses anything
  shorter; a relay re-publish lands inside the same bound; and a DLQ replay can come weeks later, so a row whose
  message still has a pending dead letter for the same consumer is never pruned. The pruner deletes oldest first,
  1,000 rows per short transaction over a `processed_at` index, under a per-schema transaction advisory lock so
  replicas take turns instead of contending. Time-partitioned inbox tables (drop a whole day at once) would be
  cheaper at very high volume, but need partition management for a table that batched deletes keep small anyway.
- **No transaction held across third-party calls.** The payment and shipping services call the gateway or carrier
  first, with the order id as the provider's idempotency key, and only then open the transaction that records the
  result, writes the reply to the outbox and claims the inbox row.
- **Business failures are events, infrastructure failures are retries.** A declined card is a normal
  `payment.failed` event that the saga compensates; a gateway timeout is retried with backoff and ends in the DLQ.
  Retrying a decline would never succeed, and compensating a timeout would cancel orders that would have gone through.
- **Shipping runs last.** Booking is the step most expensive to undo, so it runs after stock and money are
  secured; a shipping *failure* only needs refund and release. Cancelling a booking exists only for the timeout
  case, where the saga cannot know whether the booking happened.
- **Timeouts compensate the unknown step too.** After a deadline the saga cannot tell "never happened" from "will
  happen later", so it undoes both, and participants turn an undo-before-do into a tombstone. This is cheaper and
  safer than asking each participant for status before compensating, which races with the late command anyway.
- **Parallel, but ordered per order.** Consumers shard deliveries across workers by order id (FNV hash), the same
  per-key ordering a Kafka partition gives, without partitions. Different orders never wait for each other;
  one order's messages are handled in delivery order (retries can still reorder them, which the saga tolerates).
- **Deadlock-free reservations.** Stock rows are updated in SKU order inside a savepoint, so concurrent orders lock
  rows in the same order and a partial reservation rolls back without aborting the transaction.

## Tests

```bash
make test   # go test -race ./... (needs Postgres: TEST_DATABASE_URL, default postgres://postgres@127.0.0.1:5432/postgres)
make lint   # golangci-lint
```

Integration tests create a throwaway database per test and run JetStream in-process. Without `TEST_DATABASE_URL`
they skip; CI sets `EOP_REQUIRE_DB=1` so a missing database fails the build instead.

| Area | What is covered |
| --- | --- |
| Saga | every transition including timeouts; ignored stale/duplicate events; a property test over 5,000 random sagas with duplicate and out-of-order replies (always terminates, compensates exactly what was done, never twice); a second property test over 5,000 sagas with arbitrarily delayed commands and replies and randomly firing deadlines, modelling the participants' tombstones (a cancelled order never holds stock, money or a shipment); a third over 5,000 sagas where customers cancel at random moments (an accepted cancel always ends CANCELLED; only terminal or compensating orders refuse one) |
| Customer cancel | each state's compensations and reason, deadline, history and hooks; repeat and compensating requests change nothing; completed refused (`409`), unknown order; 12 concurrent cancels accept exactly one; end to end in `RESERVED` and `PAID` with the step still retrying (no money, stock or shipment kept), trace span and link, metrics, API validation, dashboard proxy |
| Stuck orders | overdue / timed-out / idle classification and order, terminal and fresh orders excluded, limits, API parameter validation, dashboard join with pending dead letters |
| Deadlines | every forward command carries exactly the deadline stored on the order, compensations and events none; scanner times out each state with the right compensations, batches with `SKIP LOCKED`, skips terminal and unexpired orders |
| Payment, shipping | refund before charge voids it and refuses the late charge without calling the gateway; refund finds and returns a capture the service never recorded; gateway void and carrier cancel semantics |
| Inventory | reserve takes stock and replies; a re-sent command (new message id) answers the recorded outcome without taking stock twice; a rejected line rolls back the lines locked before it; release returns stock exactly once; release before reserve leaves a tombstone that refuses the late reserve; invalid quantities and unknown commands are permanent errors; 20 orders racing for the same SKUs in opposite line order never oversell and never deadlock |
| DLQ store | the recorder is idempotent per DLQ stream sequence and takes ids from the envelope; replay publishes on the original subject with a fresh broker dedup id and resolves the row; a failed publish leaves it pending; replay and discard refuse resolved or missing dead letters; 8 concurrent replays publish once; list filters, limits and counts |
| Outbox | only committed rows are relayed, in order; stop-and-resume on publish failure; pipelined publishing overlaps round trips, never exceeds its in-flight limit, stores a 500-message backlog in exact commit order in a real JetStream, and on a rejected or unsendable message marks only what the broker acknowledged and retries the failure before the unsent rest; `MaxInFlight=1` stays strict; one span per publish with the broker's verdict; NOTIFY wake-up; crash-after-publish republish de-duplicated by JetStream; only one of two relays active; retention cleanup |
| Inbox | duplicates skipped; failed handlers leave no record; 8 concurrent duplicates processed once. Retention: only rows past the window are pruned, per schema, in batches; a row with a pending dead letter for its consumer is kept (and goes once the dead letter is resolved); a redelivery inside the window is still a duplicate after a prune; four replicas pruning at once delete every row exactly once; a replica yields while another holds the prune lock; `0` disables it; config refuses a window shorter than the stream's max age |
| Consumer | ack, retry with backoff then success, DLQ after max attempts with headers, permanent errors, undecodable and panicking messages; workers run orders in parallel and keep each order's messages in order; messages queued longer than the ack deadline are not redelivered; an outage longer than every retry together dead-letters nothing and lets only probes through; a message that always fails cannot keep the breaker open and still reaches the DLQ; messages past their deadline are dropped without running the handler, during an outage without reaching the dependency, and after a failed last attempt without a dead letter (unless the error is permanent) |
| Circuit breaker | on a fake clock (`testing/synctest`): failure ratio over the sliding window, declines and cancelled calls ignored, probe back-off and cap, one probe at a time in arrival order, abandoned waiters and probes that never call give their slot back, stale results ignored |
| End to end | happy path (and its metrics), out of stock, unknown SKU, decline + release, shipping failure + refund + release, HTTP API and idempotency keys, gateway outage → DLQ → replay → completed, discard; a reserve, charge or booking stuck in the DLQ times out, compensates, and its replay is refused; a failing compensation is re-sent until it succeeds; a gateway outage with 40 orders waiting, with and without the breaker, and one that outlasts the saga deadlines (no customer is charged); replaying an expired charge does nothing |
| Chaos | 60 concurrent random orders, 30% gateway and carrier failure, every message delivered twice: all orders terminal, stock conserved per SKU, reserved stock equals live reservations, no cancelled order keeps money or stock, every completed order has payment, stock and shipment, no duplicate reached the state machine. A second run with 400 ms deadlines and a quarter of the orders slowed down (about 15 time out mid-flight) checks the same invariants plus no shipment for a cancelled order, with late commands dropped and, on lagging clocks, handled. A third cancels half the orders at random moments (in every saga state). A fourth has breakers opening and probing throughout |
| Metrics | hooks, route-pattern labels, `/metrics` output, scrape-time database gauges (and a broken database reported, not panicked on), alert rules and the Grafana dashboard only use exported metrics |
| Tracing | propagation round trips (map and NATS headers), parent-based sampling, error status; the relay's publish span continues the enqueuing transaction's trace; the consumer's process span is a child of the producer; a whole saga (and a timed-out one) is one trace with no orphans; a DLQ replay continues the order's trace and links the operator's request; the dashboard forwards trace context |
| Load generator | percentiles, a full run against a fake API, rate limiting, timeouts |
| Dashboard, dlqctl, migrations, config | proxying, DLQ actions and status codes, degraded upstream, CLI commands (`stuck` lists the urgent order first with its blocking dead letter), concurrent migrations |

CI runs lint, the full suite with the race detector against Postgres 16, `promtool` config checks and alert-rule
unit tests, a `docker compose` smoke test of every saga path (including cancelling a stuck order through the dashboard and riding out a gateway outage), the stuck listing (API and `dlqctl stuck`) and every
service's `/metrics`, and an observability job that boots the monitoring profile and runs
[`scripts/observability-check.sh`](scripts/observability-check.sh): one order's trace must reach Jaeger with spans
from all four services, every Prometheus target must be up with every alert rule loaded, and Grafana must have the
dashboard and healthy Prometheus and Jaeger datasources. Run it locally with `make up-observability` then
`make observability-check`.

## Project layout

```
cmd/                     order-service, inventory-service, payment-service, shipping-service, dashboard, dlqctl, loadgen
internal/saga            pure saga state machine
internal/orders          order API, store, orchestrator, deadlines + timeout scanner
internal/inventory       stock reservation participant
internal/payment         payment participant + fake idempotent gateway
internal/shipping        shipping participant + fake carrier
internal/outbox          transactional outbox + relay
internal/inbox           idempotent message processing
internal/breaker         circuit breaker whose callers wait instead of failing
internal/consumer        JetStream consumer runner: order-keyed workers, backoff, retries, DLQ
internal/metrics         Prometheus registry, hooks, scrape-time database collector
internal/tracing         OpenTelemetry setup, W3C propagation through outbox rows and NATS headers
internal/loadgen         load generator
internal/dlq             DLQ recorder, replay/discard
internal/dashboard       dashboard API + embedded UI
internal/messaging       envelope, subjects, contracts, JetStream setup
internal/db              pool, embedded migrations
internal/e2e             whole-pipeline tests
deploy/prometheus        scrape config, alert rules, promtool rule tests
deploy/grafana           datasource + dashboard provisioning, pipeline dashboard
```
