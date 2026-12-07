# Real-Time E-Commerce Analytics & Order Anomaly Detection

MPCS 53014 Big Data Systems project. Historical analytics (Spark + Hive/Parquet) plus a **simulated** live order stream
(Kafka replay → Spark Structured Streaming → **HBase** → FastAPI → Streamlit) with explainable anomaly alerts and an
unsupervised Spark ML (KMeans) outlier indicator. The main version runs on the **course cluster** (HDFS, Hive, YARN, MSK Kafka,
HBase); a single-machine Docker Compose version with PostgreSQL is kept for local development (see the end of this file).

> **Data honesty.** The Olist dataset is not bundled (licence). With the CSVs in `data/raw/` the pipeline uses real Olist; otherwise it falls back to a **synthetic, Olist-shaped fixture** (`data/sample/`, 4,000 fake orders). The dashboard, API and logs label this
> loudly. "Live" input is **historical replay** (`source=olist_replay`) plus clearly marked synthetic anomaly injections
> (`source=synthetic_injection`) – not a real order feed. Alerts are anomaly indicators, **not confirmed fraud**. Currency: BRL.

## Submission information (MPCS 53014 final project)

| Item | Where |
|---|---|
| Source code | this repository / zip. Cluster version: `cluster/` (HBase store, batch/stream/API runners) plus the shared `batch/ ml/ producer/ dashboard/ sql/`; Docker version: `streaming/ api/ scripts/ docker/` |
| Code repository link | https://github.com/ZoeyChen-0615/bigdata_final_proj |
| Demo video | https://drive.google.com/file/d/1S5aoXS3bPF4MAkrqprctexGraTAHzUhW/view?usp=sharing |
| Screenshots | [Screenshots](#screenshots) below (files in `docs/screenshots/`) |
| Cluster setup | [cluster/](cluster/) (`env.sh`, `run_batch.sh`, `run_train.sh`, `reset.sh`, `start_stream.sh`, `start_producer.sh`, `start_serving.sh`, `smoke_test.sh`). Everything uses its own namespace on the shared cluster: HDFS `/user/hadoop/zoeychen_ecom`, Hive database `zoeychen_ecom`, HBase tables `zoeychen_*`, Kafka topic `zoeychen_orders`. Details and measured results: [docs/cluster.md](docs/cluster.md). |
| Docker setup (local alternative) | [docker/Dockerfile.spark](docker/Dockerfile.spark), [docker/Dockerfile.app](docker/Dockerfile.app), [docker-compose.yml](docker-compose.yml) (PostgreSQL serving store). Images are built locally from these Dockerfiles; none is published. |
| Datasets | **Not included in the repo** (size/licence); Olist Brazilian E-Commerce: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce . Nothing needs to be downloaded to run the project: without real data it automatically uses a small, clearly labelled **synthetic** sample bundled in `data/sample/`. To use the real Olist data, run `scripts/download_data.sh` (one command; it downloads inside Docker) or place the CSVs in `data/raw/` manually. On the cluster the six CSVs used are uploaded to HDFS (`/user/hadoop/zoeychen_ecom/raw`); to reproduce, download the CSVs from the Kaggle page above into an HDFS directory and set `DATA_DIR` in `cluster/env.sh`. |
| Project summary / layout | [docs/project_summary.md](docs/project_summary.md), [docs/architecture.md](docs/architecture.md), [docs/data_model.md](docs/data_model.md) |
| Results, measurements, limitations | [docs/evaluation.md](docs/evaluation.md), [IMPLEMENTATION_STATUS.md](IMPLEMENTATION_STATUS.md) |

**Quick start on the cluster** (from the master node, code copied to `~/zoeychen_ecom`, Olist CSVs in HDFS): `cluster/run_batch.sh`, `cluster/run_train.sh`, `cluster/reset.sh`, `cluster/start_stream.sh`, `cluster/start_serving.sh`, `cluster/start_producer.sh --rate 50 --inject-anomalies`, then tunnel `ssh -L 18762:localhost:18762 -L 18761:localhost:18761 hadoop@<master>` and open http://localhost:18762. `cluster/smoke_test.sh` runs everything end to end (23 assertions). The Docker version's quick start is under "Docker version" below.

## Running on the cluster
The project is already deployed on the course cluster, in my own namespace:

| Item | Value |
|---|---|
| Cluster | MPCS 53014 course EMR cluster, master node `ec2-18-222-123-32.us-east-2.compute.amazonaws.com` (user `hadoop`, ssh key pair `zoeychen_key_pair`) |
| Project folder | `~/zoeychen_ecom` (code in `batch/ ml/ producer/ dashboard/ cluster/`, logs `stream.log api.log ui.log`) |
| Hive database / HDFS / HBase / Kafka | `zoeychen_ecom` / `/user/hadoop/zoeychen_ecom` / tables `zoeychen_*` / topic `zoeychen_orders` |

Batch layer and ML model are already built on the cluster (data in HDFS, Hive tables, HBase KPIs), so a demo needs only the live part. Open **two terminals**:

**Terminal 1 - on the cluster** (runs the pipeline):
```bash
ssh -i <key> hadoop@ec2-18-222-123-32.us-east-2.compute.amazonaws.com
cd ~/zoeychen_ecom
./cluster/reset.sh
./cluster/start_stream.sh
./cluster/start_serving.sh
./cluster/start_producer.sh --rate 10 --inject-anomalies --loop
```
Wait about 40 seconds between `start_stream.sh` and opening the dashboard (`reset.sh` recreates the live HBase tables and the streaming job needs time to start). If the dashboard shows an error right after a reset, wait a few seconds and refresh the page. `reset.sh` clears the live state, `start_stream.sh` starts Spark Structured Streaming, `start_serving.sh` starts the API and dashboard, and `start_producer.sh` sends events (stop with Ctrl-C; keep it running while viewing the dashboard).

**Terminal 2 - on your laptop** (lets the browser reach the dashboard; leave it open, it prints nothing):
```bash
ssh -i <key> -N -L 18762:localhost:18762 -L 18761:localhost:18761 hadoop@ec2-18-222-123-32.us-east-2.compute.amazonaws.com
```
Then open http://localhost:18762 (API docs: http://localhost:18761/docs). The live charts fill in about 30 seconds after the producer starts; the "Historical" part at the top is available immediately.

Optional (Terminal 1, or a third terminal on the cluster):
```bash
./cluster/run_batch.sh && ./cluster/run_train.sh        # rebuild the batch layer and ML model (about 2 minutes each)
. cluster/env.sh && $PY cluster/check.py                # HBase row counts
. cluster/env.sh && $PY cluster/evaluate.py             # detectors vs injected anomalies
./cluster/smoke_test.sh                                 # full automatic test, 23 assertions, about 6 minutes
kill $(cat stream.pid api.pid ui.pid)                   # stop stream, API and dashboard
```
The ssh private key is not in this repository; it will be provided on request.

## Architecture (cluster version)
```
Olist CSV (HDFS) ─ Spark batch ETL on YARN ─► Parquet (partitioned by year/month, HDFS) + Hive external tables/views (db zoeychen_ecom)
        ├─► historical KPIs, category/daily sales, learned P99 thresholds ─► HBase zoeychen_batch_* / zoeychen_thresholds
        ├─► Spark ML KMeans (train split only) ─► HDFS model + P99 distance threshold ─► HBase
        └─► replay_orders.csv
Producer (replay + injection) ─► kafka-console-producer (IAM) ─► MSK topic zoeychen_orders
        ─► Spark Structured Streaming (event time, 2-min watermark, HDFS checkpoints)
        ─► HBase zoeychen_events / alerts / windows / windows_src / rejects / status (idempotent puts) ─► FastAPI (read-only) ─► Streamlit
```
HBase row keys are the serving-layer design: recent-order/alert tables use an inverted-timestamp key so a scan returns the newest rows first and "last N minutes" is a bounded range scan; keys come from event data only, so a replayed micro-batch overwrites the same cells (idempotent). The API never scans raw events for totals; it sums per-minute pre-aggregates. See [docs/cluster.md](docs/cluster.md), [docs/architecture.md](docs/architecture.md), [docs/data_model.md](docs/data_model.md), [docs/evaluation.md](docs/evaluation.md).

## Docker version (local alternative, PostgreSQL)
### Prerequisites
Docker Desktop (≥ 6 GB RAM allocated; developed on Apple Silicon/arm64) and `python3` on the host (only to generate the fixture).

### Commands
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

#### Using real Olist data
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
- **Spark Structured Streaming + idempotent HBase puts.** Chosen so restarts and replays are safe (keys derived from event data) rather than claiming transactional exactly-once. Not taken: Kafka transactions/exactly-once sinks (more moving parts), Cassandra, Flink.
- **Hive via Spark.** On the cluster the tables live in the shared Hive metastore (own database) over Parquet on HDFS; the Docker version uses an embedded Derby metastore (single writer).
- **Explainable rules first, ML second.** Thresholds are learned from history (P99), every alert states value/threshold/reason. KMeans distance is a separate unsupervised indicator, not a fraud probability. Not taken: supervised fraud models (no labels in Olist) and an isolation forest / autoencoder (more complexity, harder to explain). Weakness found: the ML features (amount, item count) largely duplicate the rules and cannot see bursts.
- **Tumbling 5-minute burst windows.** Simple and cheap; a burst straddling a window edge can be missed. A sliding window would fix this at the cost of duplicate alerts per burst.
- **Streamlit polling the API.** Simple and robust. Not taken: websockets/Server-Sent Events push.
- **HBase on the cluster instead of PostgreSQL (changed after instructor feedback).** The first version used Docker + PostgreSQL; PostgreSQL is a single-node database and does not scale out. The serving store is now HBase (range-partitioned, horizontally scalable, key-ordered scans), the files live in HDFS, batch runs on YARN, Kafka is the cluster's MSK. Paths not taken: HBase counters for totals (increments are not idempotent under replay); Phoenix/SQL on HBase (not needed for fixed query patterns).
- **Known limits of the cluster version** (also in [docs/cluster.md](docs/cluster.md)): the streaming job runs in Spark `local[4]` on the master node rather than on YARN executors, because the HBase client (happybase) is installed only in a private virtualenv (I did not modify the shared cluster); the producer is a single process piping into the Kafka console producer; the HBase Thrift gateway is a single endpoint; the kafka health check is TCP reachability only.

## How AI was used
- AI wrote the tests and documentation.
- AI helped complete the testing: it ran the pipeline and the tests on the cluster, debugged problems, and produced the measurements in `docs/evaluation.md` and `docs/cluster.md`.

## Screenshots
Cluster version, real Olist data (files in `docs/screenshots/`).

| Step | Screenshot |
|---|---|
| Batch ETL on YARN: data-quality `PASS`, KPIs, learned thresholds | ![batch](docs/screenshots/c01_batch_etl.png) |
| Hive tables and query result (database `zoeychen_ecom`) | ![hive](docs/screenshots/c02_hive.png) |
| Streaming job started (MSK topic, watermark, windows, ML model loaded) | ![stream](docs/screenshots/c03_stream_log.png) |
| Producer replaying orders into MSK | ![producer](docs/screenshots/c04_producer.png) |
| HBase serving tables filled by the streaming job | ![hbase](docs/screenshots/c05_hbase_counts.png) |
| Cluster smoke test: 23 assertions passed | ![smoke](docs/screenshots/c06_smoke_test.png) |
| Dashboard: historical (batch layer) | ![historical](docs/screenshots/05_dashboard_historical.webp) |
| Dashboard: live replay (speed layer) | ![live](docs/screenshots/06_dashboard_live.webp) |
| Dashboard: anomaly alerts with reasons | ![alerts](docs/screenshots/07_dashboard_alerts.webp) |

The three dashboard screenshots were taken from the first (Docker/PostgreSQL) run; the page code is unchanged and shows the same numbers. The Docker-version terminal screenshots are kept as `01`–`04` in `docs/screenshots/`.

