
SELECT
    order_status,

    COUNT(*) AS total_orders,

    SUM(is_delivered) AS delivered_orders,

    SUM(is_canceled) AS canceled_orders,

    ROUND(AVG(delivery_days), 2) AS average_delivery_days,

    ROUND(
        AVG(approval_to_carrier_days),
        2
    ) AS average_approval_to_carrier_days

FROM {{ ref('int_orders_enriched') }}

GROUP BY order_status
