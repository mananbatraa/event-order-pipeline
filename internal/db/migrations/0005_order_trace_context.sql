-- The W3C trace context of the request that placed the order. Saga timeouts
-- fire from a background scanner with no incoming message, so they use this
-- to join the order's trace.
ALTER TABLE orders.orders ADD COLUMN IF NOT EXISTS trace_context jsonb NOT NULL DEFAULT '{}'::jsonb;
