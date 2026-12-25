"""PostgreSQL DDL for the streaming sink, audit log and dead-letter audit table."""

from __future__ import annotations

SCHEMA_SQL = """
CREATE SCHEMA IF NOT EXISTS core;
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS core.orders (
    event_id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL UNIQUE,
    venue_id TEXT NOT NULL,
    customer_id TEXT,
    channel TEXT NOT NULL,
    table_size INTEGER NOT NULL CHECK (table_size > 0),
    payment_method TEXT NOT NULL,
    order_ts TIMESTAMPTZ NOT NULL,
    gross_revenue NUMERIC(12, 2) NOT NULL CHECK (gross_revenue >= 0),
    discount_amount NUMERIC(12, 2) NOT NULL CHECK (discount_amount >= 0),
    net_revenue NUMERIC(12, 2) NOT NULL CHECK (net_revenue >= 0),
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS core.order_items (
    order_id TEXT NOT NULL REFERENCES core.orders(order_id) ON DELETE CASCADE,
    line_no INTEGER NOT NULL,
    item_id TEXT NOT NULL,
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    unit_price NUMERIC(10, 2) NOT NULL CHECK (unit_price >= 0),
    discount_pct NUMERIC(5, 4) NOT NULL CHECK (discount_pct >= 0 AND discount_pct <= 1),
    line_gross NUMERIC(12, 2) NOT NULL,
    line_net NUMERIC(12, 2) NOT NULL,
    PRIMARY KEY (order_id, line_no)
);

CREATE INDEX IF NOT EXISTS idx_order_items_item_id ON core.order_items (item_id);

CREATE TABLE IF NOT EXISTS ops.event_log (
    id BIGSERIAL PRIMARY KEY,
    event_id TEXT NOT NULL,
    order_id TEXT,
    outcome TEXT NOT NULL CHECK (outcome IN ('inserted', 'duplicate')),
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_event_log_event_id ON ops.event_log (event_id);

CREATE TABLE IF NOT EXISTS ops.dead_letters (
    id BIGSERIAL PRIMARY KEY,
    topic TEXT NOT NULL,
    partition INTEGER NOT NULL,
    "offset" BIGINT NOT NULL,
    key TEXT,
    payload TEXT NOT NULL,
    errors TEXT[] NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (topic, partition, "offset")
);

CREATE TABLE IF NOT EXISTS ops.dead_letter_replays (
    id BIGSERIAL PRIMARY KEY,
    dead_letter_id BIGINT NOT NULL REFERENCES ops.dead_letters(id) ON DELETE CASCADE,
    event_id TEXT NOT NULL,
    order_id TEXT NOT NULL,
    replayed_payload TEXT NOT NULL,
    replayed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_dead_letter_replays_dead_letter_id
    ON ops.dead_letter_replays (dead_letter_id);

CREATE OR REPLACE VIEW core.venue_revenue_summary AS
SELECT
    venue_id,
    count(*) AS orders_count,
    sum(net_revenue)::numeric(14, 2) AS net_revenue,
    sum(discount_amount)::numeric(14, 2) AS discount_amount,
    round(avg(net_revenue), 2) AS avg_ticket
FROM core.orders
GROUP BY venue_id
"""

SCHEMA_STATEMENTS: tuple[str, ...] = tuple(
    statement.strip() for statement in SCHEMA_SQL.split(";") if statement.strip()
)
