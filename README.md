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
| Code repository link | https://github.com/ZoeyChen-0615/ecommerce-realtime-analytics (shared with the instructor's GitHub account `mspertus`) |
| Demo video | **TODO: paste video link or filename** (script: [docs/demo_script.md](docs/demo_script.md)) |
| Screenshots | **TODO: add images to `docs/screenshots/` and list them here** |
| Datasets | **Not included** (size/licence). Olist Brazilian E-Commerce: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce . It was **not** placed on the course cluster; the project runs locally in Docker. Put the CSVs in `data/raw/` (see "Using real Olist data"). Without them a small labelled synthetic fixture in `data/sample/` is used. |
| Project summary / layout | [docs/project_summary.md](docs/project_summary.md), [docs/architecture.md](docs/architecture.md), [docs/data_model.md](docs/data_model.md) |
| Results, measurements, limitations | [docs/evaluation.md](docs/evaluation.md), [IMPLEMENTATION_STATUS.md](IMPLEMENTATION_STATUS.md) |

**Quick start for a grader (about 10 minutes plus first image build):** `cp .env.example .env`, then `scripts/run_batch.sh`, `scripts/train_model.sh`, `scripts/start_stream.sh`, `docker compose up -d api dashboard`, `scripts/start_producer.sh`, open http://localhost:8501. `scripts/smoke_test.sh` runs everything end to end with 29 assertions.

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
`scripts/download_data.sh` (needs Kaggle credentials) or download manually into `data/raw/`; then re-run `scripts/run_batch.sh`,
`scripts/train_model.sh`, `scripts/reset_demo.sh`. `data/raw` is preferred automatically when all required CSVs exist. This path has been run on the real dataset (see docs/evaluation.md). Quick download without the Kaggle CLI: `pip install kagglehub` then `kagglehub.dataset_download('olistbr/brazilian-ecommerce')` and copy the CSVs into `data/raw/`.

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
- **Docker Compose, pinned versions, KRaft Kafka.** Reproducible on a laptop (Apple Silicon verified); no ZooKeeper, no cloud account.

## How AI was used
**Tool:** Claude Code (Anthropic's AI coding assistant, Claude Sonnet 5.5) in the Claude desktop app. AI use is permitted for this assignment; this section describes it in full.

**What I (the student) did**
- Chose the project topic and supplied the project specification that Claude worked from: the problem statement, the overall architecture (Olist batch layer, Kafka + Spark Structured Streaming speed layer, PostgreSQL/FastAPI/Streamlit serving layer, optional Spark ML), the required tables/endpoints, the implementation phases and the acceptance tests.
- Obtained the Olist dataset from Kaggle and loaded it into the project.
- Directed the work, looked at the running dashboard and the results, asked for corrections (e.g. a dashboard formatting bug I spotted in a screenshot), checked the deliverable requirements against the course announcement, and decided what to submit.
- Recorded the demo (see the submission table above).

**What Claude did (under that specification)**
- Wrote essentially all the code, scripts, tests and documentation in this repository: Spark ETL, Hive tables/views, Kafka producer, streaming job, anomaly rules, the KMeans model, API, dashboard, Docker setup.
- Made the detailed design decisions inside the specified architecture, e.g. pre-aggregating items and payments to order grain before joining, idempotent PostgreSQL upserts, learning thresholds from historical P99 quantiles, the 2-minute watermark, tumbling burst windows, the replay/injection scheme and the evaluation method.
- Ran the pipeline in Docker, found and fixed failures (Hive view parsing, missing pandas in the Spark image, a `kafka-python` incompatibility with Python 3.12, a test assumption that held for the synthetic fixture but not for real data) and produced the measurements in `docs/evaluation.md`.

**Verification and honesty.** Every number reported here comes from actually running the code; the test and smoke-test results are reproducible with `scripts/run_tests.sh` and `scripts/smoke_test.sh`. Known gaps (single node, replay is not a real feed, untested late-event path, optional customer-relative rule not built) are listed in `IMPLEMENTATION_STATUS.md`.

**TODO (author):** if you did additional work yourself (wrote or changed code, designed parts, ran experiments), add it to "What I did" so the account is complete and accurate.
