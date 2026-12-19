WITH src AS (
    SELECT
        TRY_TO_NUMBER(TO_VARCHAR(date_key)) AS date_key,
        TRY_TO_DATE(TO_VARCHAR(full_date)) AS full_date,
        TRY_TO_NUMBER(TO_VARCHAR(day)) AS day,
        TRY_TO_NUMBER(TO_VARCHAR(month)) AS month,
        TRY_TO_NUMBER(TO_VARCHAR(quarter)) AS quarter,
        TRY_TO_NUMBER(TO_VARCHAR(year)) AS year,
        TRY_TO_NUMBER(TO_VARCHAR(week)) AS week,
        TRIM(day_name) AS day_name,
        _batch_id,
        _source_file,
        _ingested_at
    FROM {{ source('raw', 'calendar') }}
),
dedup AS (
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY date_key ORDER BY _ingested_at DESC) AS rn
    FROM src
    WHERE date_key IS NOT NULL
      AND full_date IS NOT NULL
)
SELECT
    date_key,
    full_date,
    day,
    month,
    quarter,
    year,
    week,
    day_name,
    _batch_id,
    _source_file,
    _ingested_at
FROM dedup
WHERE rn = 1
