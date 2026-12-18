
SELECT *

FROM {{ ref('mart_monthly_sales') }}

WHERE
    product_sales < 0

    OR freight_revenue < 0

    OR total_sales_value < 0
