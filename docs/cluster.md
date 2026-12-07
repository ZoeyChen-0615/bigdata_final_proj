# Cluster version (HDFS + Hive + YARN + MSK Kafka + HBase)

Main version of the project after the instructor's feedback that PostgreSQL does not scale to Big Data sizes. Same pipeline as the
Docker version, with every component replaced by its cluster counterpart.

| Layer | Docker version | Cluster version |
|---|---|---|
| Raw / batch storage | local files | HDFS `/user/hadoop/zoeychen_ecom/{raw,warehouse}` |
| Batch compute | Spark local | `spark-submit --master yarn` (3 executors) |
| Tables | Derby metastore + Hive views | cluster Hive metastore, database `zoeychen_ecom`, Parquet partitioned by year/month |
| Message bus | Kafka (KRaft container) | MSK topic `zoeychen_orders` (IAM auth, 3 partitions) |
| Speed layer | Spark Structured Streaming (container) | Spark Structured Streaming (`local[4]` on the master node), HDFS checkpoints |
| Serving store | PostgreSQL | **HBase** tables `zoeychen_*` (via Thrift + happybase) |
| API / UI | FastAPI + Streamlit containers | same FastAPI endpoints (`cluster/api.py`) + the unchanged Streamlit app, reached with an ssh tunnel |

Isolation: the cluster is shared, so everything lives under the `zoeychen_` namespace (HDFS dir, Hive DB, HBase tables, Kafka topic,
`~/zoeychen_ecom`, a private python venv). `cluster/reset.sh` only drops tables carrying that prefix. Nothing global was installed or changed.

## HBase serving design
All column family `d`. Row keys:

| Table | Row key | Why |
|---|---|---|
| `events` | `inv_ts|event_id` | inverted timestamp (`10^13 - epoch_ms`) ⇒ newest first; "recent orders" = `scan(limit=N)`, "last N minutes" = bounded range scan |
| `alerts` | `inv_ts|event_id|detector` | same; burst alerts use the window start so repeated updates overwrite one cell |
| `windows` | `window_start|window_end` | sliding 1-min / 10-s KPI windows; range scan by start |
| `windows_src` | `window_start|source` | per-minute, per-source pre-aggregate: totals and the replay/injection split never scan raw events |
| `rejects`, `status` | `md5(raw)`, `component` | malformed messages, heartbeats |
| `batch_kpis`, `batch_daily`, `batch_category`, `thresholds` | metric / date / category / name | batch-layer output |

Keys are built only from event data (never processing time), so a restarted or replayed micro-batch overwrites identical cells:
at-least-once processing + idempotent writes ⇒ effectively-once results (not transactional exactly-once). HBase counters were
deliberately not used for totals because increments are not idempotent under replay.

## Results (run on the cluster, real Olist data)
- **Batch (YARN):** data-quality `PASS`; 99,441 orders, 98,199 revenue-eligible, revenue R$ 13,494,400.74, AOV R$ 137.42, 94,983 distinct
  customers; P99 amount R$ 996.00, P99 item count 3. Identical to the Docker run.
- **Spark ML:** KMeans k=4 on 78,767 training orders; P99 squared-distance threshold 3.869; held-out alert rate 0.98 %.
- **Smoke test (`cluster/smoke_test.sh`): 23/23 assertions pass**, including all four detectors firing on injected cases, malformed
  messages rejected and counted, per-minute windows summing to the event count, restart from checkpoint with no change, and **forced
  replay from Kafka offset 0 (checkpoints deleted) with no duplicate events/alerts and identical KPI windows**.
- **Throughput test:** all 98,199 historical orders produced to MSK in ~5 s (no rate limit); Spark processed them as a single 98,199-row
  micro-batch (rules + KMeans scoring + HBase puts) in 28 s (~3.5 k events/s on `local[4]`); all rows were in HBase about a minute after the
  producer finished. The speed-layer revenue total (R$ 13,494,400.74) reconciles exactly with the batch-layer revenue.
  Detector alert counts on the full replay (no injections): high_amount 981, high_item_count 953, kmeans_distance 978, customer_burst 10
  (about 1 % per per-order detector, as designed by the P99 thresholds).
- **Serving-layer finding:** the first API version computed the live totals/by-source by scanning all raw events: with 98 k events
  `/metrics/live` took **59.5 s**. After adding the per-minute `windows_src` pre-aggregate written by the streaming job, the same call takes
  **~7 ms** (all endpoints 3–10 ms). This is the main scaling lesson: serve from pre-aggregates and key-ordered range scans, not scans.

## Limits (honest)
- Tested at the size of the Olist data (~98 k orders, ~245 MB incl. HDFS replication), not terabytes. Scaling arguments (HDFS/YARN,
  Kafka partitions, HBase regions) are by design; the 98 k-order replay is the largest measured run.
- The streaming job runs in Spark `local[4]` on the master node, not on YARN executors, because happybase is installed only in a private
  venv (the shared cluster was not modified). Running it on YARN would need the HBase client shipped to executors (e.g. `--archives`).
- HBase tables are created with a single region (no pre-splitting/salting); time-ordered keys would hot-spot one region server under
  very high write rates. Salting the key prefix is the standard fix and was not implemented.
- Kafka health in the API is TCP reachability (the Python client cannot do IAM auth); topic checks use the Kafka CLI.
- Windows aggregates drop events later than the 2-minute watermark; the raw `events` table keeps them.
- The ssh tunnel, not a public URL, exposes the dashboard.
