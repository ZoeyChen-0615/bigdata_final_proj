# Architecture

```mermaid
flowchart LR
  CSV[Olist CSV or SYNTHETIC fixture] --> ETL[Spark batch ETL]
  ETL --> PQ[(Parquet, partitioned by year/month)]
  PQ --> HV[Hive external tables + views]
  ETL --> PGB[(PostgreSQL batch_kpis, batch_*_sales, anomaly_thresholds)]
  PQ --> ML[Spark ML: Assembler+Scaler+KMeans]
  ML --> MODEL[(saved pipeline + P99 distance threshold)]
  ETL --> RP[replay_orders.csv]
  RP --> PROD[Python producer: replay + marked injections]
  PROD --> K[[Kafka ecommerce.orders]]
  K --> SS[Spark Structured Streaming]
  MODEL --> SS
  PGB -. thresholds .-> SS
  SS --> PGL[(PostgreSQL live_order_events, live_kpi_windows, anomaly_alerts, rejected_events, pipeline_status)]
  PGL --> API[FastAPI read-only]
  PGB --> API
  API --> DASH[Streamlit dashboard]
```

## Layers
| Layer | Implementation |
|---|---|
| Batch | `batch/etl.py` (PySpark): validate columns + referential integrity, pre-aggregate items and payments separately to order grain, write partitioned Parquet, register external Hive tables/views (`sql/hive_views.sql`) in a persistent embedded Derby metastore, reconcile against raw CSV control totals. `batch/queries.sql` + `run_queries.py` → [query_results.md](query_results.md). |
| Speed | `streaming/stream_job.py`: 4 streaming queries from one Kafka source: (1) per-event persistence + rule/ML alerts via `foreachBatch`; (2) sliding event-time windows (1 min / 10 s) for orders+revenue; (3) per-customer 5-minute tumbling windows for burst alerts; (4) rejected/malformed message capture. |
| Serving | PostgreSQL tables (`sql/postgres_init.sql`), idempotent upserts; read-only FastAPI (`api/main.py`); Streamlit polling fragment (`dashboard/app.py`). |
| ML | `ml/train_kmeans.py`, `ml/scoring.py`: log1p(amount) + item_count → StandardScaler → KMeans(k=4); score = squared distance to assigned centroid; alert if > P99 of **training** distances. |

## Streaming semantics
- **Event time vs processing time**: `event_time` (payload) drives windows/watermarks; `ingested_at` (DB write) is processing time.
  The producer stamps `event_time` with wall-clock now (optionally jittered into the past via `--jitter-seconds` for out-of-order demos); `original_order_timestamp` keeps the historical time.
- **Watermark**: 2 minutes. Events later than max(event_time) − 2 min are dropped from *windowed* aggregates (KPI, burst) but are still stored and rule-checked per event. Late-event handling is implemented but **not separately tested**.
- **Dedup**: `dropDuplicates(event_id, event_ts)` inside the watermark for windowed queries; `ON CONFLICT` keys for sinks.
- **Delivery guarantee**: Kafka offsets + Spark checkpoints give at-least-once processing; all sinks are idempotent upserts keyed by `event_id`, `(event_id, detector)`, `(window_start, window_end)`, so replays rewrite identical rows. Verified by restart and by deleting checkpoints (full replay from offset 0) in `scripts/smoke_test.sh`. This is *effectively-once results*, not transactional exactly-once.
- **Burst alerts**: one alert per (customer, tumbling 5-min window), key `burst|<customer_unique_id>|<window_start>`, upserted as the count grows. Limitation: a burst straddling a window boundary may be split and missed.
- **Executors**: `foreachPartition` writes to Postgres from Spark tasks; the driver never collects the stream (only the small thresholds table is read per batch).
