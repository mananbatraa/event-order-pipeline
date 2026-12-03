-- Demo catalogue. Real deployments would load stock from a warehouse feed.
INSERT INTO inventory.stock (sku, available) VALUES
    ('SKU-KEYBOARD', 500),
    ('SKU-MOUSE',    1000),
    ('SKU-MONITOR',  200),
    ('SKU-LAPTOP',   100),
    ('SKU-HEADSET',  300),
    ('SKU-RARE',     1)
ON CONFLICT (sku) DO NOTHING;
