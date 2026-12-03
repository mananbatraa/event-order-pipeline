-- Saga deadlines: every non-terminal order has a deadline; the order
-- service's timeout scanner compensates (or re-sends compensations for)
-- orders whose deadline has passed.
ALTER TABLE orders.orders
    ADD COLUMN deadline_at TIMESTAMPTZ,
    ADD COLUMN timeouts    INT NOT NULL DEFAULT 0;
UPDATE orders.orders SET deadline_at = now() + interval '1 minute'
    WHERE status NOT IN ('COMPLETED', 'CANCELLED');
CREATE INDEX orders_deadline_idx ON orders.orders (deadline_at) WHERE deadline_at IS NOT NULL;

-- Tombstones. A compensation that finds nothing to undo records that it ran,
-- so a late forward command (stuck in retries or replayed from the DLQ after
-- the saga gave up) is refused instead of taking money or booking a carrier
-- for a cancelled order. Inventory already has 'released' for this.
ALTER TABLE payments.payments DROP CONSTRAINT payments_status_check;
ALTER TABLE payments.payments ADD CONSTRAINT payments_status_check
    CHECK (status IN ('captured', 'declined', 'refunded', 'voided'));

ALTER TABLE shipping.shipments DROP CONSTRAINT shipments_status_check;
ALTER TABLE shipping.shipments ADD CONSTRAINT shipments_status_check
    CHECK (status IN ('scheduled', 'failed', 'cancelled'));
