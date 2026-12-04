-- A deep-stock SKU for load tests and benchmarks, so a long run measures the
-- pipeline rather than running the demo catalogue out of stock.
INSERT INTO inventory.stock (sku, available) VALUES ('SKU-STICKER', 10000000)
ON CONFLICT (sku) DO NOTHING;
