# Real-Time E-Commerce Analytics & Order Anomaly Detection

MPCS 53014 Big Data Systems project. Historical analytics (Spark + Hive/Parquet) plus a **simulated** live order stream
(Kafka replay → Spark Structured Streaming → PostgreSQL → FastAPI → Streamlit) with explainable anomaly alerts and an
unsupervised Spark ML (KMeans) outlier indicator.

> **Data honesty.** The Olist dataset is not bundled (licence). With the CSVs in `data/raw/` the pipeline uses real Olist; otherwise it falls back to a **synthetic, Olist-shaped fixture** (`data/sample/`, 4,000 fake orders). The dashboard, API and logs label this
> loudly. "Live" input is **historical replay** (`source=olist_replay`) plus clearly marked synthetic anomaly injections
> (`source=synthetic_injection`) – not a real order feed. Alerts are anomaly indicators, **not confirmed fraud**. Currency: BRL.

## Submission information (MPCS 53014 final project)

| Item | Where |
|---|---|
| Source code | this repository / zip (`batch/ streaming/ producer/ ml/ api/ dashboard/ sql/ scripts/ tests/`) |
| Code repository link | https://github.com/ZoeyChen-0615/ecommerce-realtime-analytics |
| Demo video | https://drive.google.com/file/d/1sJQk-XYUYoexTjqJ9zNgzzciqaaWm3Cs/view?usp=sharing |
| Screenshots | [Screenshots](#screenshots) below (files in `docs/screenshots/`) |
| Docker setup | Dockerfiles: [docker/Dockerfile.spark](docker/Dockerfile.spark) (Spark 3.5.3 + Kafka connector jars) and [docker/Dockerfile.app](docker/Dockerfile.app) (API, dashboard, producer); services and pinned images (Kafka 3.8.0, PostgreSQL 16.4): [docker-compose.yml](docker-compose.yml). No prebuilt image is published: `docker compose` builds the two images locally from these Dockerfiles on first use. The project runs in Docker, not on the course cluster (see "Design reasoning" below). |
| Datasets | **Not included in the repo** (size/licence); Olist Brazilian E-Commerce: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce . Nothing needs to be downloaded to run the project: without real data it automatically uses a small, clearly labelled **synthetic** sample bundled in `data/sample/`. To use the real Olist data, run `scripts/download_data.sh` (one command; it downloads inside Docker) or place the CSVs in `data/raw/` manually. The data is not on the course cluster. |
| Project summary / layout | [docs/project_summary.md](docs/project_summary.md), [docs/architecture.md](docs/architecture.md), [docs/data_model.md](docs/data_model.md) |
| Results, measurements, limitations | [docs/evaluation.md](docs/evaluation.md), [IMPLEMENTATION_STATUS.md](IMPLEMENTATION_STATUS.md) |

**Quick start (about 10 minutes plus first image build):** `cp .env.example .env`, then `scripts/run_batch.sh`, `scripts/train_model.sh`, `scripts/start_stream.sh`, `docker compose up -d api dashboard`, `scripts/start_producer.sh`, open http://localhost:8501. `scripts/smoke_test.sh` runs everything end to end with 29 assertions. For real data, run `scripts/download_data.sh` first.

## Architecture
```
CSV (data/raw = Olist, else data/sample = SYNTHETIC)
  └─ Spark batch ETL ─► Parquet (partitioned) + Hive external tables/views (Derby metastore, persistent)
        ├─► historical KPIs, category/daily sales, learned thresholds (P99) ─► PostgreSQL batch_* / anomaly_thresholds
        ├─► Spark ML KMeans (train split only) ─► data/models/kmeans_pipeline
        └─► data/processed/replay_orders.csv
Producer (replay + injection) ─► Kafka ecommerce.orders ─► Spark Structured Streaming (event-time, watermark, checkpoints)
        ─► PostgreSQL live_* / anomaly_alerts (idempotent upserts) ─► FastAPI (read-only) ─► Streamlit (auto-refresh)
```
Details: [docs/architecture.md](docs/architecture.md), [docs/data_model.md](docs/data_model.md), [docs/evaluation.md](docs/evaluation.md).

## Prerequisites
Docker Desktop (≥ 6 GB RAM allocated; developed on Apple Silicon/arm64) and `python3` on the host (only to generate the fixture). No paid services.

## Commands
```bash
cp .env.example .env                 # once; edit the placeholder password if you like
scripts/run_batch.sh                 # schema + Spark ETL + Hive queries (first run builds the Docker images, ~5 min)
scripts/train_model.sh               # Spark ML KMeans (optional but needed for the ML detector)
scripts/start_stream.sh              # Kafka + topic + Spark streaming job (detached)
docker compose up -d api dashboard   # http://localhost:8000/docs   http://localhost:8501
scripts/start_producer.sh            # default: 5 events/s, anomaly injection, loops (Ctrl-C to stop)
scripts/start_producer.sh --rate 20 --limit 500 --inject-anomalies --run-id demo1   # bounded run
scripts/run_tests.sh                 # unit/data tests (+ API integration tests if API is up)
scripts/smoke_test.sh                # full end-to-end check from clean live state (~6 min, 29 assertions)
scripts/reset_demo.sh                # clear live state only (topic, checkpoints, live tables, manifest)
docker compose --profile stream --profile producer --profile jobs down        # shutdown (add -v to also delete DB/Kafka volumes)
```
Producer options: `--rate --seed --limit --inject-anomalies --inject-every --loop --run-id --jitter-seconds --malformed-every`.
Streaming knobs (env on the `stream` service): `WATERMARK` (2 minutes), `KPI_WINDOW`/`KPI_SLIDE` (1 minute / 10 s), `STREAM_TRIGGER_SECONDS` (5).
Evaluate detectors against injected ground truth: `docker compose run --rm --no-deps --entrypoint python producer scripts/evaluate.py`.

### Using real Olist data
Run `scripts/download_data.sh` (downloads the CSVs into `data/raw/` from inside a Docker container; it worked without Kaggle credentials when tested), or download them manually from the Kaggle page above into `data/raw/`. Then run `scripts/run_batch.sh`, `scripts/train_model.sh` and `scripts/reset_demo.sh`. `data/raw` is preferred automatically when all required CSVs exist; otherwise the synthetic sample in `data/sample/` is used and labelled as such. The real-data path has been run end to end (see docs/evaluation.md).

## Revenue definition
`revenue = SUM(item price)` (BRL, **excluding freight**) over orders whose status is not `canceled`/`unavailable` and that have ≥1 item.
Payments are aggregated separately (`payment_amount`), so refunds/vouchers/missing payments are visible in `vw_order_quality` but do not change revenue.
`customer_unique_id` (a person) is used for burst detection and repeat-customer stats; `customer_id` is per-order in Olist.

## Troubleshooting
- `No dataset found` → run `python3 scripts/make_synthetic_fixture.py` or add Olist CSVs to `data/raw/`.
- `threshold ... missing` in the stream log → run `scripts/run_batch.sh` first.
- Streaming job status: `docker compose logs -f stream`; heartbeat/status: `curl localhost:8000/pipeline/status`.
- Derby metastore lock error → another Spark batch container is still running; wait or `docker compose --profile jobs down`.
- Port clash on 5432/8000/8501/29092 → stop the other service or edit `docker-compose.yml`.

## Design reasoning and paths not taken
- **Replay instead of a "real" live feed.** Olist is historical, so the stream is a labelled replay with new `event_time`s. Paths not taken: scraping or calling a live e-commerce API (needs accounts/paid access and would not be reproducible) and generating a purely fake stream (would hide the Olist provenance).
- **Lambda-style layers.** Batch for exact historical totals and learned thresholds, a speed layer for per-event/windowed results, a serving layer that decouples the UI. Not taken: Kappa (streaming only) because exact P99 thresholds and Hive/Parquet table design were course goals.
- **Order-grain pre-aggregation before joins.** Items and payments are one-to-many; joining both raw would multiply rows and double count revenue. Verified by a unit test and by reconciliation with the raw CSV totals.
- **Spark Structured Streaming + PostgreSQL upserts.** Chosen so restarts and replays are safe (idempotent keys) rather than claiming transactional exactly-once. Not taken: Kafka transactions/exactly-once sinks (more moving parts), Cassandra/HBase serving store (Postgres is simpler to query and test), Flink.
- **Hive via Spark with an embedded Derby metastore.** Not taken: a standalone HiveServer2 + Hadoop stack, which risks consuming the whole project in infrastructure debugging. Limitation: single writer.
- **Explainable rules first, ML second.** Thresholds are learned from history (P99), every alert states value/threshold/reason. KMeans distance is a separate unsupervised indicator, not a fraud probability. Not taken: supervised fraud models (no labels in Olist) and an isolation forest / autoencoder (more complexity, harder to explain). Weakness found: the ML features (amount, item count) largely duplicate the rules and cannot see bursts.
- **Tumbling 5-minute burst windows.** Simple and cheap; a burst straddling a window edge can be missed. A sliding window would fix this at the cost of duplicate alerts per burst.
- **Streamlit polling the API.** Simple and robust. Not taken: websockets/Server-Sent Events push.
- **Docker and PostgreSQL instead of the course cluster and HBase.**
  - *PostgreSQL is a better fit for this project.* The dataset has about 100,000 orders, and the dashboard mainly needs simple SQL queries and data updates (idempotent upserts), so HBase's scale is not needed.
  - *Docker makes testing easier.* I can restart the streaming job and replay Kafka messages to check for duplicate data without affecting other students on the shared cluster.
  - *PostgreSQL is not installed on the course cluster.* I checked the cluster: I would need to install and manage a database service myself, which may not be appropriate for a shared course environment.

## How AI was used
- AI wrote the tests and documentation.
- AI ran the pipeline in Docker, debugged it, and produced the measurements in `docs/evaluation.md`.

## Screenshots
All taken from a run on the real Olist dataset.

| Step | Screenshot |
|---|---|
| Batch ETL: data-quality `PASS`, KPIs, learned thresholds | ![batch](docs/screenshots/01_batch_etl.png) |
| Hive query results (monthly revenue) | ![hive](docs/screenshots/02_hive_queries.png) |
| Services running (Kafka, PostgreSQL, API, dashboard, streaming job) | ![services](docs/screenshots/03_services_running.png) |
| Streaming job started (watermark, windows, ML model loaded) | ![stream](docs/screenshots/03b_stream_log.png) |
| Producer replaying orders into Kafka | ![producer](docs/screenshots/04_producer.png) |
| Dashboard: historical (batch layer) | ![historical](docs/screenshots/05_dashboard_historical.webp) |
| Dashboard: live replay (speed layer) | ![live](docs/screenshots/06_dashboard_live.webp) |
| Dashboard: anomaly alerts with reasons | ![alerts](docs/screenshots/07_dashboard_alerts.webp) |
