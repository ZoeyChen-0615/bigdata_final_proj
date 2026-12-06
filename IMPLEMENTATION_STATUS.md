# Implementation status (verified by actually running it, 2026-11-16/17)

Spec used: `../README_Ecommerce_BigData_Project.md` (no `PROJECT_SPEC.md` existed). Runs: Docker on macOS arm64. Initially built on a synthetic fixture; **then re-run end to end on the real Olist dataset** (downloaded with `kagglehub`, no credentials needed).

## Checklist
| Item | Status | Evidence |
|---|---|---|
| Docker Compose with pinned images (Spark 3.5.3, Kafka 3.8.0, Postgres 16.4) | ✅ | `docker-compose.yml`; images built/pulled and used |
| Data acquisition/validation; clear message when missing | ✅ | `batch/common.py`, `scripts/download_data.sh` |
| **Real Olist data loaded** | ✅ | 99,441 orders in `data/raw`; batch DQ PASS; smoke test 29/29; `docs/evaluation.md` |
| Synthetic fixture (labelled) | ✅ | `scripts/make_synthetic_fixture.py`, `data/sample/README.txt` |
| Spark ETL, order grain, no fan-out, DQ + control totals | ✅ | batch log "PASS"; `tests/test_etl.py` |
| Parquet partitioned + Hive tables/views (persistent Derby metastore) | ✅ | 5 tables + 4 views listed by `run_queries.py`; standalone HiveServer not used |
| ≥3 Hive analytical queries on dataset | ✅ (5) | `docs/query_results.md` |
| KPIs/thresholds seeded to Postgres | ✅ | `/metrics/historical`, `anomaly_thresholds` |
| Kafka producer (rate/seed/limit/inject/loop, unique ids, provenance) | ✅ | `producer/replay_producer.py`, `tests/test_producer.py` |
| Structured Streaming: schema parse, bad-record path, event-time windows, watermark, checkpoints | ✅ | smoke test; `rejected_events` |
| Rules: high amount, high items, customer burst (learned thresholds) | ✅ | alerts fire for injected cases (smoke + evaluate) |
| Customer-relative amount rule (optional) | ❌ not implemented | – |
| Idempotent upserts; restart/forced replay no duplicates | ✅ | smoke test section 4 |
| FastAPI endpoints incl. real `/health` | ✅ | integration tests + smoke (503 when DB down) |
| Streamlit dashboard, auto-refresh, separation, badges, error states | ✅ (headless-verified) | `streamlit.testing AppTest` rendered all sections against live API with no exceptions; **not visually inspected in a browser** (preview unavailable) |
| Spark ML KMeans train/save/reload/score; metrics; vs rules | ✅ | `data/models/kmeans_metrics.json`, `docs/evaluation.md` |
| Tests | ✅ | `scripts/run_tests.sh`: 10 unit/data + 9 API integration passed (on real data; one fixture-specific assertion was relaxed) |
| End-to-end smoke test from clean live state | ✅ | `scripts/smoke_test.sh`: **29 passed, 0 failed** |
| Docs (README, architecture, data_model, evaluation, demo script, proposal) | ✅ | `docs/` |
| Low-resource mode | ⚠️ partial | only env knobs (trigger interval, driver memory); no dedicated profile |
| Late-event (beyond watermark) behaviour | ⚠️ implemented, untested | `--jitter-seconds` exists |

## Observed results
See `docs/evaluation.md` (real data: revenue R$ 13.49 M, latency p50 4.8 s at 60 ev/s, recall 1.0 on synthetic injections, ~1% alert rate on replayed real orders).

## Known issues / notes
- `kafka-python` 2.0.2 is broken on Python 3.12, so the app image uses `kafka-python-ng` 2.2.3.
- With real data the dashboard shows the green Olist banner; the synthetic-fixture warning appears only if `data/raw` is absent. `data/raw` is git-ignored (Kaggle licence).
- Burst windows are tumbling (boundary-straddling bursts may be split).
- Nothing was committed to git (the folder is not a git repo); `.env` is git-ignored and holds only a placeholder password.
