-- Hive-compatible views over the Parquet-backed external tables (database ecom).
-- Revenue definition: SUM(item price), excluding freight, for orders whose status is not canceled/unavailable.

CREATE OR REPLACE VIEW vw_daily_sales AS
SELECT to_date(purchase_ts)                         AS sale_date,
       COUNT(*)                                     AS orders,
       ROUND(SUM(item_amount), 2)                   AS revenue_brl,
       ROUND(SUM(freight_amount), 2)                AS freight_brl,
       ROUND(SUM(item_amount) / COUNT(*), 2)        AS avg_order_value_brl
FROM fact_order
WHERE status NOT IN ('canceled', 'unavailable') AND item_count > 0
GROUP BY to_date(purchase_ts);

CREATE OR REPLACE VIEW vw_category_sales AS
SELECT COALESCE(p.category_name, 'unknown')         AS category,
       COUNT(DISTINCT i.order_id)                   AS orders,
       COUNT(*)                                     AS items,
       ROUND(SUM(i.price), 2)                       AS revenue_brl
FROM fact_order_item i
JOIN fact_order o ON o.order_id = i.order_id
LEFT JOIN dim_product p ON p.product_id = i.product_id
WHERE o.status NOT IN ('canceled', 'unavailable')
GROUP BY COALESCE(p.category_name, 'unknown');

-- customer_unique_id identifies a person; customer_id is per-order in Olist.
CREATE OR REPLACE VIEW vw_customer_history AS
SELECT c.customer_unique_id,
       COUNT(*)                                     AS orders,
       ROUND(SUM(o.item_amount), 2)                 AS revenue_brl,
       MIN(o.purchase_ts)                           AS first_purchase_ts,
       MAX(o.purchase_ts)                           AS last_purchase_ts
FROM fact_order o
JOIN dim_customer c ON c.customer_id = o.customer_id
WHERE o.status NOT IN ('canceled', 'unavailable') AND o.item_count > 0
GROUP BY c.customer_unique_id;

CREATE OR REPLACE VIEW vw_order_quality AS
SELECT status,
       COUNT(*)                                                         AS orders,
       SUM(CASE WHEN item_count = 0 THEN 1 ELSE 0 END)                  AS orders_without_items,
       SUM(CASE WHEN item_count > 0 AND payment_count = 0 THEN 1 ELSE 0 END) AS orders_without_payment,
       SUM(CASE WHEN item_count > 0 AND payment_count > 0
                 AND ABS(payment_amount - (item_amount + freight_amount)) > 0.01 THEN 1 ELSE 0 END) AS payment_mismatch
FROM fact_order
GROUP BY status;
