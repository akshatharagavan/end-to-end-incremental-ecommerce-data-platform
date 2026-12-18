
SELECT *

FROM {{ ref('int_order_items_enriched') }}

WHERE
    price < 0

    OR freight_value < 0

    OR ABS(
        total_item_value - (price + freight_value)
    ) > 0.01
