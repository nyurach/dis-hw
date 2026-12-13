-- SQLite schema (the SQL side). The flat CSV is normalised into
-- 3 dimension tables (customers, stores, products) + 1 fact table (transactions).
-- Run automatically by `go run . -init`.

DROP VIEW  IF EXISTS transactions_full;
DROP TABLE IF EXISTS replication_log;
DROP TABLE IF EXISTS transactions;
DROP TABLE IF EXISTS customers;
DROP TABLE IF EXISTS stores;
DROP TABLE IF EXISTS products;

-- Customer_* columns that describe the person (stable over time).
CREATE TABLE customers (
    customer_id     TEXT PRIMARY KEY,
    customer_name   TEXT,
    customer_age    INTEGER,
    customer_gender TEXT
);

-- Store_* + location columns (Country/Region/City depend only on the store).
CREATE TABLE stores (
    store_id   TEXT PRIMARY KEY,
    store_name TEXT NOT NULL,
    country    TEXT NOT NULL,
    region     TEXT,
    city       TEXT
);

-- Product_* columns.
CREATE TABLE products (
    product_id          TEXT PRIMARY KEY,
    product_name        TEXT,
    product_category    TEXT,
    product_subcategory TEXT
);

-- One row per transaction line. Customer_Segment stays here because the same
-- customer has different segments on different transactions in the CSV.
CREATE TABLE transactions (
    transaction_id       TEXT PRIMARY KEY,
    order_id             TEXT NOT NULL,
    customer_id          TEXT NOT NULL REFERENCES customers,
    customer_segment     TEXT,
    order_date           TEXT NOT NULL CHECK (order_date GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
    order_time           TEXT NOT NULL CHECK (order_time GLOB '[0-9][0-9]:[0-9][0-9]:[0-9][0-9]'),
    sales_channel        TEXT,
    store_id             TEXT NOT NULL REFERENCES stores,
    product_id           TEXT NOT NULL REFERENCES products,
    quantity             INTEGER NOT NULL,   -- a few negative values exist in the CSV (anomalies), kept as-is
    unit_price           REAL NOT NULL,
    discount_percentage  REAL NOT NULL DEFAULT 0,
    sales_amount         REAL NOT NULL,
    cost_amount          REAL NOT NULL,
    profit               REAL NOT NULL,
    payment_method       TEXT,
    order_status         TEXT,
    shipping_method      TEXT,
    delivery_days        INTEGER,
    return_flag          INTEGER NOT NULL DEFAULT 0 CHECK (return_flag IN (0, 1)),
    return_reason        TEXT,
    sales_representative TEXT,
    promotion_code       TEXT,
    customer_rating      REAL,
    inventory_level      INTEGER,
    -- Order_Year is derived, so it is a generated column instead of stored data.
    order_year           INTEGER GENERATED ALWAYS AS (CAST(substr(order_date, 1, 4) AS INTEGER)) STORED,
    -- replication metadata
    replicated           INTEGER NOT NULL DEFAULT 0,   -- 1 = this row also lives in the NoSQL database
    version              INTEGER NOT NULL DEFAULT 1,
    updated_at           TEXT NOT NULL
);

CREATE INDEX tx_date       ON transactions (order_date DESC, order_time DESC);
CREATE INDEX tx_customer   ON transactions (customer_id);
CREATE INDEX tx_order      ON transactions (order_id);
CREATE INDEX tx_replicated ON transactions (replicated);

-- Replication log / transactional outbox. Every change to a shared row is
-- written here in the SAME database transaction as the change itself; the
-- replicator goroutine ships pending entries to the NoSQL database in order.
CREATE TABLE replication_log (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    transaction_id TEXT NOT NULL,
    op             TEXT NOT NULL CHECK (op IN ('upsert', 'delete')),
    version        INTEGER NOT NULL,
    payload        TEXT,                -- JSON of the new record state
    status         TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'applied')),
    attempts       INTEGER NOT NULL DEFAULT 0,
    last_error     TEXT,
    created_at     TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    applied_at     TEXT
);
CREATE INDEX log_status ON replication_log (status, id);

-- Convenience view: the original flat CSV shape, rebuilt with joins.
-- Try: SELECT * FROM transactions_full LIMIT 5;
CREATE VIEW transactions_full AS
SELECT t.transaction_id, t.order_id,
       t.customer_id, c.customer_name, c.customer_age, c.customer_gender, t.customer_segment,
       t.order_date, t.order_time, t.sales_channel,
       t.store_id, s.store_name, s.country, s.region, s.city,
       t.product_id, p.product_name, p.product_category, p.product_subcategory,
       t.quantity, t.unit_price, t.discount_percentage, t.sales_amount, t.cost_amount, t.profit,
       t.payment_method, t.order_status, t.shipping_method, t.delivery_days,
       t.return_flag, t.return_reason, t.sales_representative, t.promotion_code,
       t.customer_rating, t.inventory_level, t.order_year,
       t.replicated, t.version, t.updated_at
FROM transactions t
JOIN customers c USING (customer_id)
JOIN stores    s USING (store_id)
JOIN products  p USING (product_id);
