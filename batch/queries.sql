-- name: Q1 Monthly revenue and month-over-month growth
SELECT month, orders, revenue_brl,
       ROUND(100 * (revenue_brl - LAG(revenue_brl) OVER (ORDER BY month)) / LAG(revenue_brl) OVER (ORDER BY month), 1) AS mom_growth_pct
FROM (SELECT date_format(sale_date, 'yyyy-MM') AS month, SUM(orders) AS orders, ROUND(SUM(revenue_brl), 2) AS revenue_brl
      FROM vw_daily_sales GROUP BY date_format(sale_date, 'yyyy-MM')) m
ORDER BY month;

-- name: Q2 Top 5 categories and share of total revenue
SELECT category, orders, revenue_brl,
       ROUND(100 * revenue_brl / SUM(revenue_brl) OVER (), 1) AS revenue_share_pct
FROM vw_category_sales
ORDER BY revenue_brl DESC
LIMIT 5;

-- name: Q3 Repeat-customer rate (by customer_unique_id, not customer_id)
SELECT COUNT(*) AS customers,
       SUM(CASE WHEN orders > 1 THEN 1 ELSE 0 END) AS repeat_customers,
       ROUND(100 * SUM(CASE WHEN orders > 1 THEN 1 ELSE 0 END) / COUNT(*), 2) AS repeat_rate_pct
FROM vw_customer_history;

-- name: Q4 Data-quality: orders by status with missing items / payments / payment mismatch
SELECT * FROM vw_order_quality ORDER BY orders DESC;

-- name: Q5 Order value distribution (revenue-eligible orders)
SELECT COUNT(*) AS orders,
       ROUND(percentile_approx(item_amount, 0.5), 2)  AS p50,
       ROUND(percentile_approx(item_amount, 0.95), 2) AS p95,
       ROUND(percentile_approx(item_amount, 0.99), 2) AS p99,
       ROUND(MAX(item_amount), 2)                     AS max_amount
FROM fact_order
WHERE status NOT IN ('canceled', 'unavailable') AND item_count > 0;
