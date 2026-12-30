-- The shop's operational database. Debezium reads the five public tables from the write-ahead log.

CREATE TABLE products (
    sku             text PRIMARY KEY,
    name            text NOT NULL,
    category        text NOT NULL,
    unit_price      numeric(10, 2) NOT NULL,
    lead_time_hours int NOT NULL,
    updated_at      timestamptz NOT NULL
);

CREATE TABLE stock_levels (
    sku         text NOT NULL REFERENCES products,
    location_id text NOT NULL,
    on_hand     int NOT NULL CHECK (on_hand >= 0),
    reserved    int NOT NULL CHECK (reserved >= 0),
    updated_at  timestamptz NOT NULL,
    PRIMARY KEY (sku, location_id)
);

-- Append only. Every change to on_hand should have a row here, so
-- on_hand = sum(quantity) is a rule the lakehouse can check on its own.
CREATE TABLE stock_movements (
    movement_id   bigint PRIMARY KEY,
    sku           text NOT NULL,
    location_id   text NOT NULL,
    movement_type text NOT NULL,          -- opening, receipt, sale
    quantity      int NOT NULL,           -- signed
    reference     text,
    event_ts      timestamptz NOT NULL,   -- when it happened
    recorded_at   timestamptz NOT NULL    -- when the database heard about it
);

CREATE TABLE orders (
    order_id    bigint PRIMARY KEY,
    sku         text NOT NULL,
    location_id text NOT NULL,
    quantity    int NOT NULL,
    status      text NOT NULL,            -- placed, shipped, cancelled
    channel     text NOT NULL,            -- online, store
    placed_at   timestamptz NOT NULL,
    updated_at  timestamptz NOT NULL
);

CREATE TABLE purchase_orders (
    po_id       bigint PRIMARY KEY,
    sku         text NOT NULL,
    location_id text NOT NULL,
    quantity    int NOT NULL,
    status      text NOT NULL,            -- open, received
    ordered_at  timestamptz NOT NULL,
    eta         timestamptz NOT NULL,
    updated_at  timestamptz NOT NULL
);

CREATE PUBLICATION shop_cdc FOR TABLE products, stock_levels, stock_movements, orders, purchase_orders;

-- The answer key. Written by the simulator, never published to Kafka, read only by the evaluation.
CREATE SCHEMA truth;
CREATE TABLE truth.lost_sales   (event_ts timestamptz, sku text, location_id text, quantity int);
CREATE TABLE truth.manual_edits (event_ts timestamptz, sku text, location_id text, quantity int);
CREATE TABLE truth.nightly_flags (run_ts timestamptz, sku text, location_id text, hours_of_cover double precision,
                                  hours_to_delivery double precision);
