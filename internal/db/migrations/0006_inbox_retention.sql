-- Inbox retention: the pruner deletes inbox rows older than INBOX_RETENTION
-- oldest first, in small batches. These indexes let it find the oldest rows
-- (and the metrics scrape read the oldest row's age) without a full scan.
CREATE INDEX IF NOT EXISTS orders_inbox_processed_at_idx ON orders.inbox (processed_at);
CREATE INDEX IF NOT EXISTS inventory_inbox_processed_at_idx ON inventory.inbox (processed_at);
CREATE INDEX IF NOT EXISTS payments_inbox_processed_at_idx ON payments.inbox (processed_at);
CREATE INDEX IF NOT EXISTS shipping_inbox_processed_at_idx ON shipping.inbox (processed_at);

-- The pruner keeps any inbox row whose message still has a pending dead letter
-- for the same consumer, because a replay of that dead letter may arrive long
-- after the retention window. Pending dead letters are few; this index keeps
-- the anti-join cheap.
CREATE INDEX IF NOT EXISTS dead_letters_pending_message_idx
    ON ops.dead_letters (message_id, consumer) WHERE status = 'pending';
