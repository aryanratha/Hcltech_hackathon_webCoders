-- Gold Conformed Dimension 1/5: Dim_Date (includes -1 Unknown member for late-arriving dates)
SELECT
    -1 AS date_key,
    CAST('1900-01-01' AS DATE) AS full_date,
    1 AS day,
    1 AS month,
    1 AS quarter,
    1900 AS year,
    1 AS week,
    'Unknown' AS day_name

UNION ALL

SELECT
    date_key,
    full_date,
    day,
    month,
    quarter,
    year,
    week,
    day_name
FROM {{ ref('stg_calendar') }}
