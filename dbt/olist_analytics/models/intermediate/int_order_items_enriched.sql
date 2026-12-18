
SELECT
    i.order_item_sk,

    i.order_id,
    i.order_item_id,
    i.order_sk,

    o.order_status,
    o.purchase_timestamp,
    o.purchase_date,

    p.product_sk,
    p.product_id,
    p.product_category_name,
    p.product_category_english,

    s.seller_sk,
    s.seller_id,
    s.seller_city,
    s.seller_state,

    i.shipping_limit_date_key,

    i.price,
    i.freight_value,
    i.total_item_value,
    i.quantity

FROM {{ ref('stg_order_items') }} i

INNER JOIN {{ ref('int_orders_enriched') }} o
    ON i.order_sk = o.order_sk

LEFT JOIN {{ ref('stg_products') }} p
    ON i.product_sk = p.product_sk

LEFT JOIN {{ ref('stg_sellers') }} s
    ON i.seller_sk = s.seller_sk
