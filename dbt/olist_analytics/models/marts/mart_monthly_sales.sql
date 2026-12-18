
SELECT
    YEAR(purchase_date) AS calendar_year,
    MONTH(purchase_date) AS calendar_month,

    DATE_FORMAT(purchase_date, '%M') AS month_name,

    COUNT(DISTINCT order_id) AS total_orders,

    COUNT(*) AS total_order_items,

    ROUND(SUM(price), 2) AS product_sales,

    ROUND(SUM(freight_value), 2) AS freight_revenue,

    ROUND(SUM(total_item_value), 2) AS total_sales_value,

    ROUND(AVG(price), 2) AS average_item_price

FROM {{ ref('int_order_items_enriched') }}

WHERE purchase_date IS NOT NULL

GROUP BY
    YEAR(purchase_date),
    MONTH(purchase_date),
    DATE_FORMAT(purchase_date, '%M')
