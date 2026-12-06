# Evaluation — real Olist data (Kaggle `olistbr/brazilian-ecommerce`, v2)

Environment: macOS arm64, Docker Desktop (10 CPUs / 7.7 GB), Spark 3.5.3 `local[2]`, Kafka 3.8.0 single broker, PostgreSQL 16.4.
All numbers below were measured in this repo by running the pipeline; the earlier synthetic-fixture run is summarised in the appendix.

## Batch (real data)
- 99,441 orders → `fact_order` 99,441 rows = distinct orders (no join fan-out). Σ item price 13,591,643.70 and Σ payment 16,008,872.12 BRL equal the raw CSV totals. 0 orphan items/payments, 0 orders without customers.
- Revenue-eligible orders (not canceled/unavailable, ≥1 item): 98,199; excluded 1,234. Revenue (item price, excl. freight) **R$ 13,494,400.74**, freight R$ 2,241,126.29, AOV **R$ 137.42**, 94,983 distinct customers (`customer_unique_id`), purchases 2016-09-04 → 2018-10-17.
- Five Hive queries ran against the persisted metastore ([query_results.md](query_results.md)). Highlights: top category health_beauty (9.3% of revenue), then watches_gifts, bed_bath_table; **repeat-customer rate 3.04%** (2,887 of 94,983); order value P50 R$ 86.90, P95 399.78, P99 ≈ 990, max 13,440.
- Data-quality findings (Q4): 369 delivered orders have payments differing from item+freight by > R$ 0.01 (vouchers/installment rounding); 603 `unavailable` and 164 `canceled` orders have no items; 1 delivered order has no payment. These do not affect revenue by definition but are visible in `vw_order_quality`.
- Q1 note: the 2016-09/10/12 and 2018-09 months are near-empty in Olist itself, so month-over-month growth there is meaningless (e.g. +21,312%).
- Volume disclosure: ~100k orders is moderate, not internet-scale.

## Learned thresholds (from the 98,199 eligible orders)
amount P99 = R$ 996.00; item_count P99 = 3 (alert when > 3); burst N = 5 orders per `customer_unique_id` per 5-min window (configurable; only 10 of 94,983 customers ever placed more than 5 orders, max 16, so natural bursts in a shuffled replay are essentially impossible); KMeans squared-distance P99 (train) = 4.816.

## Streaming (real-data replay)
- **Latency** (event_time → `ingested_at`, 5 s trigger), 1,621 events at 60 ev/s: p50 4.8 s, p95 7.8 s. (A steady 5 ev/s run was measured only on the fixture: p50 6.2 s, p95 8.5 s.) The 5 s micro-batch interval sets the floor.
- Throughput tested only up to 60 events/s; no stress or soak test.
- `scripts/smoke_test.sh` on real data: **29 passed, 0 failed**, including restart with checkpoint and forced full replay from Kafka offset 0 (events 321, alerts 24, windows 7 rows / Σorders 1926 unchanged ⇒ idempotent upserts), malformed-message rejection, idle detection ~35 s after the producer stops, and HTTP 503 on DB outage.
- Not verified: late events beyond the watermark (`--jitter-seconds` exists but untested), multi-broker Kafka.

## Detectors vs documented injections (`scripts/evaluate.py`)
Run `eval2`: 1,500 replayed real orders + 121 injected events (13 high-amount, 12 high-item-count, 12 burst groups × 8), seed 7.

| Detector | TP | FP | FN | Precision | Recall | Alerts on replayed real orders |
|---|---|---|---|---|---|---|
| high_amount (> P99) | 13 | 19 | 0 | 0.41 | 1.00 | 19 / 1500 = 1.27% |
| high_item_count (> P99) | 12 | 12 | 0 | 0.50 | 1.00 | 12 / 1500 = 0.80% |
| customer_burst (unit = customer window) | 12 | 0 | 0 | 1.00 | 1.00 | 0 natural bursts |
| kmeans_distance (vs per-order injections) | 25 | 17 | 0 | 0.60 | 1.00 | 17 / 1500 = 1.13% |

Caveats — read before quoting:
1. Precision/recall measure recovery of **synthetic injections** set well above P99; recall 1.0 is by construction. Olist has no fraud labels, so this says nothing about real fraud detection.
2. The "false positives" are genuine but unusual real orders in the top ~1% of a heavy-tailed distribution; a P99 rule flags ~1% of normal traffic by definition. They are anomalies, not fraud.
3. KMeans uses only log1p(amount) and item_count, so it mostly duplicates the two per-order rules and cannot see bursts. Train n = 78,460, held-out n = 19,739, cluster sizes 36,642 / 34,065 / 6,974 / 779, held-out alert rate 0.93% (target 1%). Scores are outlier indicators, not probabilities.
4. Rule-vs-ML comparison = the table above (same events). The optional customer-relative amount rule is **not implemented**.

## Batch vs streaming
Batch computes exact P99 thresholds and totals over all history; the stream applies those frozen thresholds per event and keeps windowed state bounded by the 2-minute watermark. Live window totals cover only replayed/injected events and must never be added to the historical totals.

## Limitations
Single-node local Spark/Kafka; replay is not a real feed; embedded Derby Hive metastore (single writer, no HiveServer2); tumbling burst windows can split a boundary-straddling burst; no dedicated low-resource profile; dashboard verified headlessly (Streamlit AppTest), not by eye in a browser.

## Appendix: synthetic-fixture run (earlier)
4,000 fake orders: revenue R$ 330,982.19, AOV R$ 86.87, P99 amount R$ 379.58, repeat rate 21.27%; same smoke test passed 29/29; evaluation recall 1.0 for all detectors. These values describe the generator, not Olist.
