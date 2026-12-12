-- Owned by Order Service, so it never reads Inventory's products table.
CREATE TABLE prices (
    product_id TEXT PRIMARY KEY,
    price_cents BIGINT NOT NULL CHECK (price_cents > 0)
);

INSERT INTO prices (product_id, price_cents) VALUES
    ('iphone', 99900),
    ('airpods', 17900),
    ('macbook', 199900);
