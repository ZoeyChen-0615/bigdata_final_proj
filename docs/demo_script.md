# Demo script (3–5 minutes)

Prep (before the demo): `scripts/run_batch.sh && scripts/train_model.sh && scripts/start_stream.sh && docker compose up -d api dashboard`, then `scripts/reset_demo.sh && scripts/start_stream.sh` for a clean live panel. Open http://localhost:8501.

1. **(30 s) Framing.** Point at the banner: data source (synthetic fixture unless Olist is in `data/raw`), BRL, "live" = replay, alerts ≠ fraud.
2. **(45 s) Historical section.** KPI cards, monthly revenue, top categories; mention fact/dim tables, partitioned Parquet, Hive views, order-grain pre-aggregation (no join fan-out). Show `docs/query_results.md`.
3. **(30 s) Health strip.** Kafka reachable, Spark running, watermark, "idle / no events yet".
4. **(60 s) Start the stream.** In a terminal: `scripts/start_producer.sh --rate 10 --inject-anomalies --inject-every 20 --loop`. Within ~10 s: orders/minute and revenue charts move, recent orders appear, processed-event counter climbs, status → active.
5. **(60 s) Alerts.** Show alert table: rule reasons with value vs threshold, burst alert with customer, 🧪 synthetic badge, ML row labelled "KMeans, unsupervised". Explain P99 thresholds learned in batch.
6. **(30 s) Resilience.** `docker compose --profile stream restart stream`; counts do not change (idempotent upserts). Stop the producer (Ctrl-C): event counter freezes, status flips to idle after ~30 s.
7. **(15 s) Close.** `scripts/smoke_test.sh` result (29/29) and `docs/evaluation.md` limitations.
