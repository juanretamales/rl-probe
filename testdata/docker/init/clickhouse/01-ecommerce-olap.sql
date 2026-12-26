-- ClickHouse OLAP realistic e-commerce & telemetry dataset for RL Probe local testing

CREATE DATABASE IF NOT EXISTS rl_sample;

CREATE TABLE IF NOT EXISTS rl_sample.products (
    product_id UInt32,
    sku String,
    name String,
    category LowCardinality(String),
    unit_price Decimal(10, 2),
    active UInt8,
    created_at DateTime
) ENGINE = MergeTree()
ORDER BY product_id;

CREATE TABLE IF NOT EXISTS rl_sample.orders (
    order_id UInt64,
    customer_id UInt32,
    status LowCardinality(String),
    total_amount Decimal(12, 2),
    currency LowCardinality(String),
    order_ts DateTime
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(order_ts)
ORDER BY (order_ts, order_id);

CREATE TABLE IF NOT EXISTS rl_sample.web_events (
    event_id UUID,
    session_id String,
    event_type LowCardinality(String),
    page_path String,
    latency_ms UInt32,
    event_ts DateTime
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_ts)
ORDER BY (event_type, event_ts);

INSERT INTO rl_sample.products VALUES
(1, 'SKU-1001', 'Mechanical Keyboard', 'Electronics', 129.90, 1, now()),
(2, 'SKU-1002', 'USB-C Hub 8-in-1', 'Electronics', 49.50, 1, now()),
(3, 'SKU-2001', 'Ergonomic Chair', 'Furniture', 349.00, 1, now()),
(4, 'SKU-3001', 'Standing Desk Mat', 'Office', 39.99, 1, now());

INSERT INTO rl_sample.orders VALUES
(10001, 501, 'PAID', 179.40, 'USD', now() - INTERVAL 2 DAY),
(10002, 502, 'SHIPPED', 349.00, 'USD', now() - INTERVAL 1 DAY),
(10003, 503, 'PENDING', 39.99, 'USD', now() - INTERVAL 3 HOUR);

INSERT INTO rl_sample.web_events VALUES
(generateUUIDv4(), 'sess-a1', 'page_view', '/catalog', 24, now() - INTERVAL 1 HOUR),
(generateUUIDv4(), 'sess-a1', 'add_to_cart', '/product/SKU-1001', 42, now() - INTERVAL 55 MINUTE),
(generateUUIDv4(), 'sess-b2', 'checkout', '/checkout', 115, now() - INTERVAL 10 MINUTE);
