
SELECT
    seller_sk,
    seller_id,
    seller_zip_code_prefix,
    seller_city,
    seller_state

FROM {{ source('warehouse', 'dim_seller') }}
