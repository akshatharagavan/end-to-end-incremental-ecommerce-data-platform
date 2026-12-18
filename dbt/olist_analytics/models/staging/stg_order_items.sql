
SELECT
    order_item_sk,
    order_sk,
    order_id,
    order_item_id,

    product_sk,
    seller_sk,

    shipping_limit_date_key,

    price,
    freight_value,
    total_item_value,
    quantity

FROM {{ source('warehouse', 'fact_order_items') }}
