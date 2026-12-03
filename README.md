# event-order-pipeline

An event-driven order pipeline in Go that shows the patterns real payment and commerce backends rely on to stay
correct when the network, the broker and third parties misbehave:

- **Transactional outbox** in Postgres, relayed to **NATS JetStream** (LISTEN/NOTIFY wake-ups, ordered, single active relay)
- **Idempotent consumers** through a per-service **inbox** table, plus broker-side de-duplication
- **Retries with exponential backoff and jitter**, then a **dead-letter queue** with a **replay tool** (`dlqctl`) and dashboard buttons
- An **orchestrated saga** with **compensations**: release stock, refund payment
- A **web dashboard** showing live order states, per-order saga timelines and the DLQ
- Tests against **real Postgres and an embedded JetStream server**, including a **chaos test** where every message is
  delivered twice and the payment gateway and carrier fail 30% of the time

![Dashboard](docs/dashboard.png)

*A shipping failure (no carrier serves AQ) after payment: the saga refunds the payment, releases the stock and
cancels the order. One charge is in the DLQ after the gateway stayed down for 5 attempts, ready to replay.*

## Architecture

```mermaid
flowchart LR
    client([Client]) -->|POST /v1/orders| OS

    subgraph OS[order-service]
        API[HTTP API] --> ODB[(orders schema<br/>orders + outbox + inbox)]
        SAGA[Saga orchestrator] --> ODB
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
    COMPENSATING --> CANCELLED: all compensations confirmed
    COMPLETED --> [*]
    CANCELLED --> [*]
```

The state machine (`internal/saga`) is pure: `Apply(state, event) -> (next state, commands)`. The orchestrator
locks the order row, applies the event, writes the new state, a history entry and the resulting commands to the
outbox, and records the event in its inbox, all in one transaction. Events that do not fit the current state
(a late reply, a replayed message) are recorded in the order's history as `ignored` and change nothing.

### Message flow and delivery guarantees

| Hop | Mechanism | Guarantee |
| --- | --- | --- |
| state change → outbox | same Postgres transaction | a message exists iff its state change committed |
| outbox → JetStream | relay holds a `pg_try_advisory_lock`, publishes in id order, marks rows published | at-least-once, in commit order per service |
| relay crash after publish, before marking | `Nats-Msg-Id` = envelope id, 10 min dedup window | broker drops the re-publish |
| JetStream → consumer | durable pull consumer, explicit ack | at-least-once |
| consumer side effects | `(consumer, message_id)` inbox row in the same transaction as the effects | effectively once |
| external calls (gateway, carrier) | idempotency key = order id | a retried call returns the first result |

## Quick start

```bash
docker compose up -d --build     # Postgres, NATS, 4 services, dashboard
open http://localhost:8090       # dashboard
./scripts/smoke.sh               # one order down every saga path + one into the DLQ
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
"payment gateway failure rate" slider to 100%, place an order, wait for it to dead-letter, set the slider back to 0%,
and press Replay: the order continues from `RESERVED` to `COMPLETED`.

### HTTP API (order-service)

| Method | Path | Notes |
| --- | --- | --- |
| `POST` | `/v1/orders` | `Idempotency-Key` header optional; a retry returns `200` with the original order and `Idempotent-Replayed: true`; the same key with a different body is `409` |
| `GET` | `/v1/orders/{id}` | order, items and saga history |
| `GET` | `/v1/orders?status=&limit=` | newest first |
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
| `PAYMENT_GATEWAY_FAILURE_RATE` | `0` (compose: `0.1`) | simulated transient gateway failures |
| `PAYMENT_LIMIT_CENTS` | `500000` | charges above this are declined |
| `CARRIER_FAILURE_RATE` | `0` (compose: `0.1`) | simulated transient carrier failures |
| `UNSERVICEABLE_COUNTRIES` | `AQ` | countries no carrier serves |
| `ORDER_SERVICE_URL`, `PAYMENT_SERVICE_URL` | localhost | dashboard upstreams |

Every service migrates the database on startup under an advisory lock, and creates the JetStream streams if they
are missing, so the start order does not matter.

## Design decisions

- **Orchestration over choreography.** With three participants and two compensation paths, a single state machine
  that owns the order's progress is easier to reason about, test exhaustively and show on a dashboard than rules
  spread across services. Participants stay simple: command in, event out.
- **NATS JetStream over Kafka.** Per-message acks, `NakWithDelay` for backoff, built-in publish de-duplication and an
  embeddable server (so integration tests need no containers) fit a work-queue style pipeline. Kafka's partitioned
  log would add ordering per key but force retry topics for backoff.
- **One active relay per schema.** Parallel `SKIP LOCKED` relays would publish faster but out of commit order. The
  relay holds a session advisory lock; standbys take over within one poll interval if it dies. The relay stops a
  batch at the first publish failure so a later message never overtakes an earlier one.
- **Inbox, not just broker dedup.** The broker's window is minutes long and only covers re-publishes. Redeliveries
  after a crash, replays from the DLQ and duplicate publishes outside the window all reach the handler; the inbox row
  in the handler's own transaction is what makes them harmless. The chaos test publishes every message twice under
  different broker ids to prove it.
- **No transaction held across third-party calls.** The payment and shipping services call the gateway or carrier
  first, with the order id as the provider's idempotency key, and only then open the transaction that records the
  result, writes the reply to the outbox and claims the inbox row.
- **Business failures are events, infrastructure failures are retries.** A declined card is a normal
  `payment.failed` event that the saga compensates; a gateway timeout is retried with backoff and ends in the DLQ.
  Retrying a decline would never succeed, and compensating a timeout would cancel orders that would have gone through.
- **Shipping is the pivot.** It has no compensation of its own, so it runs last, after stock and money are secured.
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
| Saga | every transition; ignored stale/duplicate events; a property test over 5,000 random sagas with duplicate and out-of-order replies (always terminates, compensates exactly what was done, never twice) |
| Outbox | only committed rows are relayed, in order; stop-and-resume on publish failure; NOTIFY wake-up; crash-after-publish republish de-duplicated by JetStream; only one of two relays active; retention cleanup |
| Inbox | duplicates skipped; failed handlers leave no record; 8 concurrent duplicates processed once |
| Consumer | ack, retry with backoff then success, DLQ after max attempts with headers, permanent errors, undecodable and panicking messages |
| End to end | happy path, out of stock, unknown SKU, decline + release, shipping failure + refund + release, HTTP API and idempotency keys, gateway outage → DLQ → replay → completed, discard |
| Chaos | 60 concurrent random orders, 30% gateway and carrier failure, every message delivered twice: all orders terminal, stock conserved per SKU, reserved stock equals live reservations, no cancelled order keeps money or stock, every completed order has payment, stock and shipment, no duplicate reached the state machine |
| Dashboard, dlqctl, migrations, config | proxying, DLQ actions and status codes, degraded upstream, CLI commands, concurrent migrations |

CI runs lint, the full suite with the race detector against Postgres 16, and a `docker compose` smoke test of every
saga path.

## Project layout

```
cmd/                     order-service, inventory-service, payment-service, shipping-service, dashboard, dlqctl
internal/saga            pure saga state machine
internal/orders          order API, store, orchestrator
internal/inventory       stock reservation participant
internal/payment         payment participant + fake idempotent gateway
internal/shipping        shipping participant + fake carrier
internal/outbox          transactional outbox + relay
internal/inbox           idempotent message processing
internal/consumer        JetStream consumer runner: backoff, retries, DLQ
internal/dlq             DLQ recorder, replay/discard
internal/dashboard       dashboard API + embedded UI
internal/messaging       envelope, subjects, contracts, JetStream setup
internal/db              pool, embedded migrations
internal/e2e             whole-pipeline tests
```
