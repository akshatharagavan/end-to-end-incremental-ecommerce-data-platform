
SELECT
    date_key,
    full_date,

    calendar_year,
    calendar_quarter,
    calendar_month,
    month_name,

    day_of_month,
    day_of_week,
    day_name,

    is_weekend

FROM {{ source('warehouse', 'dim_date') }}
