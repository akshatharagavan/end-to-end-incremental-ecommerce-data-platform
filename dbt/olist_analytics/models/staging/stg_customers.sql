
SELECT
    customer_sk,
    customer_id,
    customer_unique_id,

    customer_zip_code_prefix,
    customer_city,
    customer_state,

    effective_from,
    effective_to,
    is_current

FROM {{ source('warehouse', 'dim_customer') }}
