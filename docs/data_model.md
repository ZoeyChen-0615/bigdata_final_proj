# Data model

## Batch (Parquet under `data/warehouse/parquet/`, Hive database `ecom`)
| Table | Grain / key | Columns | Partitioning |
|---|---|---|---|
| `dim_customer` | 1 row per `customer_id` (PK) | customer_id, customer_unique_id, customer_city, customer_state | – |
| `dim_product` | 1 row per `product_id` (PK) | product_id, category_name (English, `unknown` if untranslated/blank), category_name_pt | – |
| `fact_order` | **1 row per order** (`order_id` PK) | order_id, customer_id, purchase_ts, status, item_amount, freight_amount, payment_amount, item_count, payment_count, source, + purchase_year/month | year, month |
| `fact_order_item` | 1 row per (order_id, order_item_id) | order_id, order_item_id, product_id, seller_id, price, freight_value, + year/month | year, month |
| `fact_payment` | 1 row per (order_id, payment_sequential) | order_id, payment_sequential, payment_type, payment_value | – |

`source` is `olist` or `synthetic_fixture`. Items and payments are each summed to order grain **before** joining (joining both raw would multiply rows N×M); this is unit-tested (`tests/test_etl.py`) and reconciled against raw CSV totals on every run.
Missing data: orders without items → `item_count=0`, amounts `0.0`; orders without payments → `payment_count=0`; canceled/unavailable orders are kept in `fact_order` but excluded from revenue/views. Orphan items/payments (no matching order) are counted and dropped; orders with unknown customers abort the job.

**Views**: `vw_daily_sales`, `vw_category_sales`, `vw_customer_history` (by `customer_unique_id`), `vw_order_quality` (`sql/hive_views.sql`).

```sql
-- revenue by month (see batch/queries.sql for 5 queries; results in docs/query_results.md)
SELECT date_format(sale_date,'yyyy-MM') m, SUM(orders), ROUND(SUM(revenue_brl),2) FROM ecom.vw_daily_sales GROUP BY 1 ORDER BY 1;
-- payment reconciliation
SELECT * FROM ecom.vw_order_quality;
```

## Serving (PostgreSQL; `sql/postgres_init.sql`, idempotent DDL)
| Table | Key | Update behavior |
|---|---|---|
| `live_order_events` | `event_id` | insert, `DO NOTHING` on conflict (event-time + ingested_at kept) |
| `live_kpi_windows` | `(window_start, window_end)` | upsert; counts overwritten with the latest full window state |
| `anomaly_alerts` | `(event_id, detector)` | upsert; one row per detector per event (several reasons per order possible); burst key described in architecture.md |
| `batch_kpis` | `metric_key` | upsert on each batch run; `batch_category_sales`, `batch_daily_sales` truncate+reload |
| `anomaly_thresholds` | `name` | learned in batch/ML (amount_p99, item_count_p99, burst_n, burst_window_minutes, kmeans_dist_p99) |
| `rejected_events` | unique `md5(raw_payload)` | malformed Kafka messages with reason |
| `pipeline_status` | `component` | heartbeat every 5 s from the streaming driver |

Extra columns beyond the spec: `customer_unique_id`, `category`, `original_order_timestamp` on events; `threshold`, `customer_unique_id`, `order_id` on alerts.

```sql
SELECT window_start, orders, revenue_brl FROM live_kpi_windows WHERE extract(second from window_start)=0 ORDER BY 1 DESC LIMIT 10;
SELECT detector, source, count(*) FROM anomaly_alerts GROUP BY 1,2;
SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch from ingested_at-event_time)) FROM live_order_events; -- latency
```

## Kafka event (`ecommerce.orders`)
JSON: event_id, order_id, customer_id, customer_unique_id, event_time, original_order_timestamp, amount_brl, item_count, category, source (`olist_replay` | `synthetic_injection`). `event_id = replay-<run_id>-<loop iteration>-<seq>`; injections `inject-<run_id>-<n>-<type>`.
