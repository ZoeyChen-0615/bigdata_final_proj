-- Serving-layer schema. Repeatable: every statement is IF NOT EXISTS.
-- Event time = when the order event is considered to occur (producer wall clock, may be jittered/late).
-- Processing/ingestion time = ingested_at (when Spark wrote the row). They are never mixed in windows.

CREATE TABLE IF NOT EXISTS live_order_events (
    event_id                 TEXT PRIMARY KEY,
    order_id                 TEXT NOT NULL,
    customer_id              TEXT,
    customer_unique_id       TEXT,
    event_time               TIMESTAMPTZ NOT NULL,
    original_order_timestamp TIMESTAMPTZ,
    amount_brl               NUMERIC(12,2) NOT NULL,
    item_count               INT NOT NULL,
    category                 TEXT,
    source                   TEXT NOT NULL,          -- olist_replay | synthetic_injection
    ingested_at              TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_live_events_time ON live_order_events (event_time DESC);

CREATE TABLE IF NOT EXISTS live_kpi_windows (
    window_start TIMESTAMPTZ NOT NULL,
    window_end   TIMESTAMPTZ NOT NULL,
    orders       BIGINT NOT NULL,
    revenue_brl  NUMERIC(14,2) NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, window_end)
);

CREATE TABLE IF NOT EXISTS anomaly_alerts (
    event_id        TEXT NOT NULL,   -- order event id, or 'burst|<customer>|<window_start>' for burst alerts
    detector        TEXT NOT NULL,   -- high_amount | high_item_count | customer_burst | kmeans_distance
    score           DOUBLE PRECISION,        -- observed value
    threshold       DOUBLE PRECISION,
    reason          TEXT NOT NULL,
    event_time      TIMESTAMPTZ NOT NULL,
    source          TEXT NOT NULL,
    customer_unique_id TEXT,
    order_id        TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, detector)
);
CREATE INDEX IF NOT EXISTS ix_alerts_time ON anomaly_alerts (event_time DESC);

CREATE TABLE IF NOT EXISTS batch_kpis (
    metric_key   TEXT PRIMARY KEY,
    metric_value TEXT NOT NULL,
    computed_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS batch_category_sales (
    category    TEXT PRIMARY KEY,
    orders      BIGINT NOT NULL,
    revenue_brl NUMERIC(14,2) NOT NULL,
    computed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS batch_daily_sales (
    sale_date   DATE PRIMARY KEY,
    orders      BIGINT NOT NULL,
    revenue_brl NUMERIC(14,2) NOT NULL
);

-- Thresholds learned from historical (batch) data; read by the streaming job every micro-batch.
CREATE TABLE IF NOT EXISTS anomaly_thresholds (
    name        TEXT PRIMARY KEY,   -- amount_p99, item_count_p99, burst_n, burst_window_minutes, kmeans_dist_p99
    value       DOUBLE PRECISION NOT NULL,
    details     TEXT,
    computed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS rejected_events (
    id           BIGSERIAL PRIMARY KEY,
    raw_payload  TEXT,
    reason       TEXT NOT NULL,
    rejected_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS pipeline_status (
    component    TEXT PRIMARY KEY,
    last_seen_at TIMESTAMPTZ NOT NULL,
    status       TEXT NOT NULL,
    details      JSONB
);

-- Keeps rejected-message inserts idempotent when a micro-batch is replayed (distinct payloads only).
CREATE UNIQUE INDEX IF NOT EXISTS ux_rejected_payload ON rejected_events ((md5(raw_payload)));
