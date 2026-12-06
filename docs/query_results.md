# Hive query results

Generated 2026-11-17T01:41:37.361630Z by `batch/run_queries.py` against the persisted Hive metastore (database `ecom`).

## Q1 Monthly revenue and month-over-month growth

```sql
SELECT month, orders, revenue_brl,
       ROUND(100 * (revenue_brl - LAG(revenue_brl) OVER (ORDER BY month)) / LAG(revenue_brl) OVER (ORDER BY month), 1) AS mom_growth_pct
FROM (SELECT date_format(sale_date, 'yyyy-MM') AS month, SUM(orders) AS orders, ROUND(SUM(revenue_brl), 2) AS revenue_brl
      FROM vw_daily_sales GROUP BY date_format(sale_date, 'yyyy-MM')) m
ORDER BY month;
```

```
  month  orders  revenue_brl  mom_growth_pct
2016-09       2       207.86             NaN
2016-10     290     44507.30         21312.2
2016-12       1        10.90          -100.0
2017-01     787    120098.27       1101719.0
2017-02    1718    244959.35           104.0
2017-03    2617    368341.32            50.4
2017-04    2377    353842.98            -3.9
2017-05    3640    503159.19            42.2
2017-06    3205    429916.61           -14.6
2017-07    3946    492287.30            14.5
2017-08    4272    568245.79            15.4
2017-09    4227    621415.91             9.4
2017-10    4547    660179.62             6.2
2017-11    7421   1003862.14            52.1
2017-12    5618    742183.79           -26.1
2018-01    7187    945456.29            27.4
2018-02    6624    837895.43           -11.4
2018-03    7168    981051.06            17.1
2018-04    6919    993592.98             1.3
2018-05    6833    992871.75            -0.1
2018-06    6145    863265.53           -13.1
2018-07    6233    878044.27             1.7
2018-08    6421    848860.10            -3.3
2018-09       1       145.00          -100.0
```

## Q2 Top 5 categories and share of total revenue

```sql
SELECT category, orders, revenue_brl,
       ROUND(100 * revenue_brl / SUM(revenue_brl) OVER (), 1) AS revenue_share_pct
FROM vw_category_sales
ORDER BY revenue_brl DESC
LIMIT 5;
```

```
             category  orders  revenue_brl  revenue_share_pct
        health_beauty    8800   1255695.13                9.3
        watches_gifts    5604   1198185.21                8.9
       bed_bath_table    9399   1035964.06                7.7
       sports_leisure    7673    979740.92                7.3
computers_accessories    6654    904322.02                6.7
```

## Q3 Repeat-customer rate (by customer_unique_id, not customer_id)

```sql
SELECT COUNT(*) AS customers,
       SUM(CASE WHEN orders > 1 THEN 1 ELSE 0 END) AS repeat_customers,
       ROUND(100 * SUM(CASE WHEN orders > 1 THEN 1 ELSE 0 END) / COUNT(*), 2) AS repeat_rate_pct
FROM vw_customer_history;
```

```
 customers  repeat_customers  repeat_rate_pct
     94983              2887             3.04
```

## Q4 Data-quality: orders by status with missing items / payments / payment mismatch

```sql
SELECT * FROM vw_order_quality ORDER BY orders DESC;
```

```
     status  orders  orders_without_items  orders_without_payment  payment_mismatch
  delivered   96478                     0                       1               369
    shipped    1107                     1                       0                 3
   canceled     625                   164                       0                 2
unavailable     609                   603                       0                 0
   invoiced     314                     2                       0                 1
 processing     301                     0                       0                 0
    created       5                     5                       0                 0
   approved       2                     0                       0                 0
```

## Q5 Order value distribution (revenue-eligible orders)

```sql
SELECT COUNT(*) AS orders,
       ROUND(percentile_approx(item_amount, 0.5), 2)  AS p50,
       ROUND(percentile_approx(item_amount, 0.95), 2) AS p95,
       ROUND(percentile_approx(item_amount, 0.99), 2) AS p99,
       ROUND(MAX(item_amount), 2)                     AS max_amount
FROM fact_order
WHERE status NOT IN ('canceled', 'unavailable') AND item_count > 0;
```

```
 orders  p50    p95   p99  max_amount
  98199 86.9 399.78 990.0     13440.0
```
