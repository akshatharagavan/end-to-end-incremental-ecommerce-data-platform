
SELECT
    o.order_sk,
    o.order_id,

    o.customer_sk,
    c.customer_id,
    c.customer_unique_id,
    c.customer_city,
    c.customer_state,

    o.order_status,

    o.purchase_timestamp,
    o.approved_timestamp,
    o.carrier_timestamp,
    o.delivered_timestamp,
    o.estimated_delivery_timestamp,

    purchase_date.full_date AS purchase_date,
    purchase_date.calendar_year,
    purchase_date.calendar_month,
    purchase_date.month_name,

    o.delivery_days,
    o.approval_to_carrier_days,

    o.is_delivered,
    o.is_canceled

FROM {{ ref('stg_orders') }} o

LEFT JOIN {{ ref('stg_customers') }} c
    ON o.customer_sk = c.customer_sk

LEFT JOIN {{ ref('stg_dates') }} purchase_date
    ON o.purchase_date_key = purchase_date.date_key
