
-- ============================================================
-- OLIST E-COMMERCE METABASE DASHBOARD
-- Database: olist_warehouse
-- MySQL 8
-- ============================================================

-- Q1. TOTAL ORDERS
SELECT
    COUNT(*) AS total_orders
FROM fact_orders;


-- Q2. TOTAL PRODUCT REVENUE
-- Excludes freight charges.
SELECT
    ROUND(SUM(price), 2) AS total_product_revenue
FROM fact_order_items;


-- Q3. AVERAGE ORDER VALUE
-- Merchandise value per order.
SELECT
    ROUND(
        SUM(foi.price) / NULLIF(COUNT(DISTINCT foi.order_id), 0),
        2
    ) AS average_order_value
FROM fact_order_items foi;


-- Q4. MONTHLY PRODUCT REVENUE
SELECT
    DATE_FORMAT(fo.purchase_timestamp, '%Y-%m') AS revenue_month,
    ROUND(SUM(foi.price), 2) AS product_revenue
FROM fact_orders fo
JOIN fact_order_items foi
    ON fo.order_sk = foi.order_sk
WHERE fo.purchase_timestamp IS NOT NULL
GROUP BY DATE_FORMAT(fo.purchase_timestamp, '%Y-%m')
ORDER BY revenue_month;


-- Q5. MONTHLY ORDER TREND
SELECT
    DATE_FORMAT(purchase_timestamp, '%Y-%m') AS order_month,
    COUNT(*) AS total_orders
FROM fact_orders
WHERE purchase_timestamp IS NOT NULL
GROUP BY DATE_FORMAT(purchase_timestamp, '%Y-%m')
ORDER BY order_month;


-- Q6. ORDER STATUS DISTRIBUTION
SELECT
    COALESCE(order_status, 'Unknown') AS order_status,
    COUNT(*) AS total_orders
FROM fact_orders
GROUP BY COALESCE(order_status, 'Unknown')
ORDER BY total_orders DESC;


-- Q7. TOP 10 PRODUCT CATEGORIES BY REVENUE
SELECT
    COALESCE(dp.product_category_english, 'Unknown') AS category,
    ROUND(SUM(foi.price), 2) AS product_revenue,
    SUM(foi.quantity) AS units_sold
FROM fact_order_items foi
JOIN dim_product dp
    ON foi.product_sk = dp.product_sk
GROUP BY COALESCE(dp.product_category_english, 'Unknown')
ORDER BY product_revenue DESC
LIMIT 10;


-- Q8. TOP 10 PRODUCTS BY REVENUE
SELECT
    dp.product_id,
    COALESCE(dp.product_category_english, 'Unknown') AS category,
    ROUND(SUM(foi.price), 2) AS product_revenue,
    SUM(foi.quantity) AS units_sold
FROM fact_order_items foi
JOIN dim_product dp
    ON foi.product_sk = dp.product_sk
GROUP BY
    dp.product_id,
    dp.product_category_english
ORDER BY product_revenue DESC
LIMIT 10;


-- Q9. CUSTOMER DISTRIBUTION BY STATE
SELECT
    COALESCE(dc.customer_state, 'Unknown') AS customer_state,
    COUNT(DISTINCT fo.order_id) AS total_orders,
    COUNT(DISTINCT dc.customer_id) AS customers
FROM fact_orders fo
JOIN dim_customer dc
    ON fo.customer_sk = dc.customer_sk
GROUP BY COALESCE(dc.customer_state, 'Unknown')
ORDER BY total_orders DESC;


-- Q10. SELLER PERFORMANCE
SELECT
    ds.seller_id,
    ds.seller_state,
    COUNT(DISTINCT foi.order_id) AS orders_handled,
    SUM(foi.quantity) AS units_sold,
    ROUND(SUM(foi.price), 2) AS product_revenue,
    ROUND(SUM(foi.freight_value), 2) AS freight_value
FROM fact_order_items foi
JOIN dim_seller ds
    ON foi.seller_sk = ds.seller_sk
GROUP BY
    ds.seller_id,
    ds.seller_state
ORDER BY product_revenue DESC
LIMIT 20;


-- Q11. FREIGHT VS PRODUCT VALUE
SELECT
    foi.price AS product_price,
    foi.freight_value,
    foi.total_item_value,
    foi.quantity
FROM fact_order_items foi
WHERE foi.price IS NOT NULL
  AND foi.freight_value IS NOT NULL
LIMIT 5000;


-- Q12. MONTHLY BUSINESS SUMMARY
SELECT
    DATE_FORMAT(fo.purchase_timestamp, '%Y-%m') AS order_month,
    COUNT(DISTINCT fo.order_id) AS total_orders,
    ROUND(SUM(foi.price), 2) AS product_revenue,
    ROUND(SUM(foi.freight_value), 2) AS freight_revenue,
    ROUND(SUM(foi.price + foi.freight_value), 2) AS total_item_value,
    ROUND(
        SUM(foi.price) /
        NULLIF(COUNT(DISTINCT fo.order_id), 0),
        2
    ) AS average_order_value
FROM fact_orders fo
JOIN fact_order_items foi
    ON fo.order_sk = foi.order_sk
WHERE fo.purchase_timestamp IS NOT NULL
GROUP BY DATE_FORMAT(fo.purchase_timestamp, '%Y-%m')
ORDER BY order_month;
