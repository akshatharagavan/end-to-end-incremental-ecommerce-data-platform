
SELECT
    COALESCE(product_category_english, 'unknown')
        AS product_category,

    COUNT(DISTINCT order_id) AS total_orders,

    COUNT(*) AS total_order_items,

    ROUND(SUM(price), 2) AS product_sales,

    ROUND(SUM(freight_value), 2) AS freight_revenue,

    ROUND(SUM(total_item_value), 2) AS total_sales_value,

    ROUND(AVG(price), 2) AS average_item_price

FROM {{ ref('int_order_items_enriched') }}

GROUP BY
    COALESCE(product_category_english, 'unknown')
