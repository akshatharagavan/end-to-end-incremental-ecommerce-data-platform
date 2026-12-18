
SELECT
    order_sk,
    order_id,
    customer_sk,

    purchase_date_key,
    approved_date_key,
    carrier_date_key,
    delivered_date_key,
    estimated_delivery_date_key,

    LOWER(TRIM(order_status)) AS order_status,

    purchase_timestamp,
    approved_timestamp,
    carrier_timestamp,
    delivered_timestamp,
    estimated_delivery_timestamp,

    delivery_days,
    approval_to_carrier_days,

    is_delivered,
    is_canceled

FROM {{ source('warehouse', 'fact_orders') }}
