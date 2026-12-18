
USE olist_warehouse;

-- =========================================================
-- QUERY 1: CTE - Monthly sales analysis
-- Grain: one row per year and month
-- =========================================================

WITH monthly_sales AS (
    SELECT
        d.year,
        d.month,
        COUNT(DISTINCT fo.order_id) AS total_orders,
        COUNT(foi.order_item_sk) AS total_items,
        SUM(foi.price) AS product_revenue,
        SUM(foi.freight_value) AS freight_revenue,
        SUM(foi.total_item_value) AS total_revenue
    FROM fact_orders fo
    JOIN fact_order_items foi
        ON fo.order_sk = foi.order_sk
    JOIN dim_date d
        ON fo.purchase_date_key = d.date_key
    GROUP BY d.year, d.month
)
SELECT
    year,
    month,
    total_orders,
    total_items,
    ROUND(product_revenue, 2) AS product_revenue,
    ROUND(freight_revenue, 2) AS freight_revenue,
    ROUND(total_revenue, 2) AS total_revenue
FROM monthly_sales
ORDER BY year, month;


-- =========================================================
-- QUERY 2: WINDOW FUNCTION - Rank products by revenue
-- =========================================================

WITH product_sales AS (
    SELECT
        p.product_id,
        p.product_category_english,
        COUNT(*) AS items_sold,
        SUM(foi.price) AS product_revenue
    FROM fact_order_items foi
    JOIN dim_product p
        ON foi.product_sk = p.product_sk
    GROUP BY
        p.product_id,
        p.product_category_english
)
SELECT
    product_id,
    product_category_english,
    items_sold,
    ROUND(product_revenue, 2) AS product_revenue,
    DENSE_RANK() OVER (
        ORDER BY product_revenue DESC
    ) AS revenue_rank
FROM product_sales
ORDER BY revenue_rank
LIMIT 20;


-- =========================================================
-- QUERY 3: WINDOW FUNCTION - Running order-item total
-- =========================================================

SELECT
    order_id,
    order_item_id,
    price,
    freight_value,
    total_item_value,
    SUM(total_item_value) OVER (
        PARTITION BY order_id
        ORDER BY order_item_id
        ROWS BETWEEN UNBOUNDED PRECEDING
        AND CURRENT ROW
    ) AS running_order_value
FROM fact_order_items
ORDER BY order_id, order_item_id
LIMIT 100;


-- =========================================================
-- QUERY 4: LAG - Compare monthly revenue
-- =========================================================

WITH monthly_sales AS (
    SELECT
        d.year,
        d.month,
        SUM(foi.total_item_value) AS monthly_revenue
    FROM fact_orders fo
    JOIN fact_order_items foi
        ON fo.order_sk = foi.order_sk
    JOIN dim_date d
        ON fo.purchase_date_key = d.date_key
    GROUP BY d.year, d.month
),
revenue_comparison AS (
    SELECT
        year,
        month,
        monthly_revenue,
        LAG(monthly_revenue) OVER (
            ORDER BY year, month
        ) AS previous_month_revenue
    FROM monthly_sales
)
SELECT
    year,
    month,
    ROUND(monthly_revenue, 2) AS monthly_revenue,
    ROUND(previous_month_revenue, 2)
        AS previous_month_revenue,
    ROUND(
        monthly_revenue - previous_month_revenue, 2
    ) AS revenue_difference
FROM revenue_comparison
ORDER BY year, month;


-- =========================================================
-- QUERY 5: CTE + ROW_NUMBER - Latest customer version
-- SCD Type 2 dimension
-- =========================================================

WITH customer_versions AS (
    SELECT
        customer_id,
        customer_unique_id,
        city,
        state,
        effective_from,
        effective_to,
        is_current,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id
            ORDER BY effective_from DESC
        ) AS version_number
    FROM dim_customer
)
SELECT
    customer_id,
    customer_unique_id,
    city,
    state,
    effective_from,
    effective_to,
    is_current
FROM customer_versions
WHERE version_number = 1
ORDER BY customer_id
LIMIT 100;
