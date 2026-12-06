# Project summary (final-deliverable item 4)

**What it is.** A real-time e-commerce operations dashboard on the public Olist dataset (99,441 orders, 2016–2018): historical analytics (batch layer), a continuously replayed order stream with anomaly alerts (speed layer), and a PostgreSQL/FastAPI/Streamlit serving layer. "Live" input is historical replay (a *simulated* feed); alerts are anomaly indicators, not confirmed fraud.

**Layout**
```
batch/      PySpark ETL, Hive queries          streaming/  Spark Structured Streaming job
producer/   Kafka replay + marked injections   ml/         Spark ML KMeans train/score
api/        FastAPI (read-only)                dashboard/  Streamlit UI
sql/        Postgres DDL, Hive views           scripts/    run/test/reset/package scripts
tests/      unit, data, API integration        docs/       architecture, data model, evaluation, demo
```

**Approach**
1. *Batch (Spark + Hive/Parquet):* items and payments are pre-aggregated to order grain before joining (no fan-out), fact/dimension tables are partitioned Parquet registered as Hive external tables with four views, and totals are reconciled against the raw CSVs. P99 amount/item thresholds are learned from history.
2. *Speed (Kafka + Spark Structured Streaming):* JSON events with explicit schema and a bad-record path; event-time sliding windows (1 min / 10 s) with a 2-minute watermark; per-customer 5-minute burst windows; checkpoints; idempotent PostgreSQL upserts so restarts/replays never duplicate rows.
3. *Anomaly detection:* explainable rules (high amount, high item count, customer burst) with value, threshold and reason; plus a separate Spark ML indicator (StandardScaler + KMeans, P99 distance threshold).
4. *Serving:* FastAPI endpoints with a real dependency health check; Streamlit auto-refresh dashboard with historical vs live separation and source badges (replayed vs synthetic-injected).

**Results (real Olist, measured):** revenue R$ 13.49 M, AOV R$ 137.42; end-to-end latency p50 4.8 s / p95 7.8 s at 60 events/s; smoke test 29/29 and 19 unit/integration tests pass; detectors recover all injected anomalies (recall 1.0 by construction) at ~1% alert rate on normal replayed orders. Limitations (single node, replay not a real feed, no fraud labels, late-event path untested, optional customer-relative rule not built) are in `docs/evaluation.md` and `IMPLEMENTATION_STATUS.md`.
