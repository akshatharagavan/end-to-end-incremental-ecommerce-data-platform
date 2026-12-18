-- Check all table counts
USE olist_warehouse;

SELECT 'dim_customer_current' AS table_name,
       COUNT(*) AS total_rows
FROM dim_customer
WHERE is_current = 1

UNION ALL

SELECT 'dim_product', COUNT(*) FROM dim_product

UNION ALL

SELECT 'dim_seller', COUNT(*) FROM dim_seller

UNION ALL

SELECT 'dim_date', COUNT(*) FROM dim_date

UNION ALL

SELECT 'fact_orders', COUNT(*) FROM fact_orders

UNION ALL

SELECT 'fact_order_items', COUNT(*) FROM fact_order_items;

--Check fact table grain

-- Every order should appear only once.
SELECT order_id, COUNT(*) AS occurrences
FROM fact_orders
GROUP BY order_id
HAVING COUNT(*) > 1;

-- Every order-item combination should appear only once.
SELECT order_id, order_item_id, COUNT(*) AS occurrences
FROM fact_order_items
GROUP BY order_id, order_item_id
HAVING COUNT(*) > 1;

-- Check referential integrity
-- Orders without a valid customer
SELECT COUNT(*) AS unmatched_customers
FROM fact_orders f
LEFT JOIN dim_customer d
    ON f.customer_sk = d.customer_sk
WHERE d.customer_sk IS NULL;

-- Order items without a valid product
SELECT COUNT(*) AS unmatched_products
FROM fact_order_items f
LEFT JOIN dim_product d
    ON f.product_sk = d.product_sk
WHERE d.product_sk IS NULL;

-- Order items without a valid seller
SELECT COUNT(*) AS unmatched_sellers
FROM fact_order_items f
LEFT JOIN dim_seller d
    ON f.seller_sk = d.seller_sk
WHERE d.seller_sk IS NULL;

-- Check SCD Type 2 customer history

SELECT
    COUNT(*) AS total_customer_versions,
    SUM(is_current = 1) AS current_versions,
    SUM(is_current = 0) AS historical_versions
FROM dim_customer;

-- Test a business query
-- Question: How many orders were placed in each year and month?
SELECT
    d.calendar_year,
    d.calendar_month,
    d.month_name,
    COUNT(*) AS total_orders
FROM fact_orders f
JOIN dim_date d
    ON f.purchase_date_key = d.date_key
GROUP BY
    d.calendar_year,
    d.calendar_month,
    d.month_name
ORDER BY
    d.calendar_year,
    d.calendar_month;


-- Question: Which product categories generate the highest sales value?
SELECT
    p.product_category_english,
    COUNT(*) AS total_order_items,
    ROUND(SUM(f.price), 2) AS total_product_sales,
    ROUND(SUM(f.freight_value), 2) AS total_freight,
    ROUND(SUM(f.total_item_value), 2) AS total_value
FROM fact_order_items f
JOIN dim_product p
    ON f.product_sk = p.product_sk
GROUP BY p.product_category_english
ORDER BY total_product_sales DESC
LIMIT 10;
