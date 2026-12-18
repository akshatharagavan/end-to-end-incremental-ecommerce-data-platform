
USE olist_warehouse;

-- OPTIMISED QUERY 1:
-- Uses the status + date index where the optimiser
-- determines that it is beneficial.

SELECT
    order_status,
    COUNT(*) AS total_orders
FROM fact_orders
WHERE order_status = 'delivered'
  AND purchase_date_key BETWEEN 20170101 AND 20171231
GROUP BY order_status;


-- OPTIMISED QUERY 2:
-- Uses the indexed product relationship where beneficial.

SELECT
    p.product_category_english,
    COUNT(*) AS total_items,
    SUM(oi.price) AS product_revenue
FROM fact_order_items oi
JOIN dim_product p
    ON oi.product_sk = p.product_sk
GROUP BY p.product_category_english
ORDER BY product_revenue DESC;


-- OPTIMISED QUERY 3:
-- Uses the order status/date filter and order_sk join.

SELECT
    COUNT(*) AS total_items,
    SUM(oi.price) AS product_revenue,
    SUM(oi.freight_value) AS freight_revenue,
    SUM(oi.total_item_value) AS total_revenue
FROM fact_orders o
JOIN fact_order_items oi
    ON o.order_sk = oi.order_sk
WHERE o.order_status = 'delivered'
  AND o.purchase_date_key BETWEEN 20170101 AND 20171231;
