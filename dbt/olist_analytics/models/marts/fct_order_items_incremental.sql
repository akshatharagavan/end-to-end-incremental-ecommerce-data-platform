
{{
    config(
        materialized='incremental'
    )
}}

SELECT
    source_items.order_id,
    source_items.order_item_id,

    source_items.product_id,
    source_items.product_category_english,

    source_items.seller_id,
    source_items.seller_city,
    source_items.seller_state,

    source_items.purchase_timestamp,

    source_items.price,
    source_items.freight_value,
    source_items.total_item_value,

    source_items.quantity

FROM {{ ref('int_order_items_enriched') }} source_items

{% if is_incremental() %}

WHERE NOT EXISTS (

    SELECT 1

    FROM {{ this }} existing

    WHERE existing.order_id = source_items.order_id
      AND existing.order_item_id = source_items.order_item_id

)

{% endif %}
