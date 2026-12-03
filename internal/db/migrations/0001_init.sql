-- One Postgres instance, one schema per service (database-per-service in
-- miniature): services never read or write each other's schemas.
CREATE SCHEMA IF NOT EXISTS orders;
CREATE SCHEMA IF NOT EXISTS inventory;
CREATE SCHEMA IF NOT EXISTS payments;
CREATE SCHEMA IF NOT EXISTS shipping;
CREATE SCHEMA IF NOT EXISTS ops;

------------------------------------------------------------------ orders
CREATE TABLE orders.orders (
    id                    UUID        PRIMARY KEY,
    customer_id           TEXT        NOT NULL,
    status                TEXT        NOT NULL,
    total_cents           BIGINT      NOT NULL CHECK (total_cents >= 0),
    currency              TEXT        NOT NULL,
    ship_country          TEXT        NOT NULL,
    payment_token         TEXT        NOT NULL,
    failure_reason        TEXT,
    pending_compensations TEXT[]      NOT NULL DEFAULT '{}',
    idempotency_key       TEXT        UNIQUE,
    request_hash          TEXT,
    version               INT         NOT NULL DEFAULT 1,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX orders_status_idx ON orders.orders (status, created_at DESC);
CREATE INDEX orders_created_idx ON orders.orders (created_at DESC);

CREATE TABLE orders.order_items (
    order_id         UUID   NOT NULL REFERENCES orders.orders (id) ON DELETE CASCADE,
    sku              TEXT   NOT NULL,
    quantity         INT    NOT NULL CHECK (quantity > 0),
    unit_price_cents BIGINT NOT NULL CHECK (unit_price_cents >= 0),
    PRIMARY KEY (order_id, sku)
);

-- Audit trail of saga transitions, shown on the dashboard.
CREATE TABLE orders.order_history (
    id          BIGSERIAL   PRIMARY KEY,
    order_id    UUID        NOT NULL REFERENCES orders.orders (id) ON DELETE CASCADE,
    from_status TEXT,
    to_status   TEXT        NOT NULL,
    event_type  TEXT        NOT NULL,
    message_id  UUID,
    detail      TEXT,
    at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX order_history_order_idx ON orders.order_history (order_id, id);

-- Transactional outbox: rows are written in the same transaction as the
-- state change and published to JetStream by the relay.
CREATE TABLE orders.outbox (
    id           BIGSERIAL PRIMARY KEY,
    message_id   UUID        NOT NULL UNIQUE,
    subject      TEXT        NOT NULL,
    body         BYTEA       NOT NULL,
    headers      JSONB       NOT NULL DEFAULT '{}'::jsonb,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ,
    attempts     INT         NOT NULL DEFAULT 0,
    last_error   TEXT
);
CREATE INDEX orders_outbox_unpublished_idx ON orders.outbox (id) WHERE published_at IS NULL;
CREATE INDEX orders_outbox_published_at_idx ON orders.outbox (published_at) WHERE published_at IS NOT NULL;

-- Inbox: one row per processed message per consumer, written in the same
-- transaction as the handler's effects. This is what makes handlers idempotent.
CREATE TABLE orders.inbox (
    consumer     TEXT        NOT NULL,
    message_id   UUID        NOT NULL,
    message_type TEXT        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, message_id)
);

------------------------------------------------------------------ inventory
CREATE TABLE inventory.stock (
    sku       TEXT PRIMARY KEY,
    available INT  NOT NULL CHECK (available >= 0),
    reserved  INT  NOT NULL DEFAULT 0 CHECK (reserved >= 0)
);

CREATE TABLE inventory.reservations (
    order_id   UUID        PRIMARY KEY,
    status     TEXT        NOT NULL CHECK (status IN ('reserved', 'rejected', 'released')),
    items      JSONB       NOT NULL,
    reason     TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Transactional outbox: rows are written in the same transaction as the
-- state change and published to JetStream by the relay.
CREATE TABLE inventory.outbox (
    id           BIGSERIAL PRIMARY KEY,
    message_id   UUID        NOT NULL UNIQUE,
    subject      TEXT        NOT NULL,
    body         BYTEA       NOT NULL,
    headers      JSONB       NOT NULL DEFAULT '{}'::jsonb,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ,
    attempts     INT         NOT NULL DEFAULT 0,
    last_error   TEXT
);
CREATE INDEX inventory_outbox_unpublished_idx ON inventory.outbox (id) WHERE published_at IS NULL;
CREATE INDEX inventory_outbox_published_at_idx ON inventory.outbox (published_at) WHERE published_at IS NOT NULL;

-- Inbox: one row per processed message per consumer, written in the same
-- transaction as the handler's effects. This is what makes handlers idempotent.
CREATE TABLE inventory.inbox (
    consumer     TEXT        NOT NULL,
    message_id   UUID        NOT NULL,
    message_type TEXT        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, message_id)
);

------------------------------------------------------------------ payments
CREATE TABLE payments.payments (
    id             UUID        PRIMARY KEY,
    order_id       UUID        NOT NULL UNIQUE,
    amount_cents   BIGINT      NOT NULL CHECK (amount_cents >= 0),
    currency       TEXT        NOT NULL,
    status         TEXT        NOT NULL CHECK (status IN ('captured', 'declined', 'refunded')),
    gateway_ref    TEXT,
    decline_reason TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Transactional outbox: rows are written in the same transaction as the
-- state change and published to JetStream by the relay.
CREATE TABLE payments.outbox (
    id           BIGSERIAL PRIMARY KEY,
    message_id   UUID        NOT NULL UNIQUE,
    subject      TEXT        NOT NULL,
    body         BYTEA       NOT NULL,
    headers      JSONB       NOT NULL DEFAULT '{}'::jsonb,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ,
    attempts     INT         NOT NULL DEFAULT 0,
    last_error   TEXT
);
CREATE INDEX payments_outbox_unpublished_idx ON payments.outbox (id) WHERE published_at IS NULL;
CREATE INDEX payments_outbox_published_at_idx ON payments.outbox (published_at) WHERE published_at IS NOT NULL;

-- Inbox: one row per processed message per consumer, written in the same
-- transaction as the handler's effects. This is what makes handlers idempotent.
CREATE TABLE payments.inbox (
    consumer     TEXT        NOT NULL,
    message_id   UUID        NOT NULL,
    message_type TEXT        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, message_id)
);

------------------------------------------------------------------ shipping
CREATE TABLE shipping.shipments (
    id              UUID        PRIMARY KEY,
    order_id        UUID        NOT NULL UNIQUE,
    country         TEXT        NOT NULL,
    status          TEXT        NOT NULL CHECK (status IN ('scheduled', 'failed')),
    carrier         TEXT,
    tracking_number TEXT,
    failure_reason  TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Transactional outbox: rows are written in the same transaction as the
-- state change and published to JetStream by the relay.
CREATE TABLE shipping.outbox (
    id           BIGSERIAL PRIMARY KEY,
    message_id   UUID        NOT NULL UNIQUE,
    subject      TEXT        NOT NULL,
    body         BYTEA       NOT NULL,
    headers      JSONB       NOT NULL DEFAULT '{}'::jsonb,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ,
    attempts     INT         NOT NULL DEFAULT 0,
    last_error   TEXT
);
CREATE INDEX shipping_outbox_unpublished_idx ON shipping.outbox (id) WHERE published_at IS NULL;
CREATE INDEX shipping_outbox_published_at_idx ON shipping.outbox (published_at) WHERE published_at IS NOT NULL;

-- Inbox: one row per processed message per consumer, written in the same
-- transaction as the handler's effects. This is what makes handlers idempotent.
CREATE TABLE shipping.inbox (
    consumer     TEXT        NOT NULL,
    message_id   UUID        NOT NULL,
    message_type TEXT        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, message_id)
);

------------------------------------------------------------------ ops
-- Dead letters recorded from the DLQ stream, for triage and replay.
CREATE TABLE ops.dead_letters (
    id               BIGSERIAL   PRIMARY KEY,
    dlq_stream_seq   BIGINT      NOT NULL UNIQUE,
    message_id       UUID,
    consumer         TEXT        NOT NULL,
    original_subject TEXT        NOT NULL,
    body             BYTEA       NOT NULL,
    headers          JSONB       NOT NULL DEFAULT '{}'::jsonb,
    error            TEXT        NOT NULL,
    attempts         INT         NOT NULL,
    status           TEXT        NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'replayed', 'discarded')),
    replay_count     INT         NOT NULL DEFAULT 0,
    dead_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolved_at      TIMESTAMPTZ
);
CREATE INDEX dead_letters_status_idx ON ops.dead_letters (status, id DESC);
