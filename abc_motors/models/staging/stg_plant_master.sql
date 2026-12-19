WITH src AS (
    SELECT
        UPPER(TRIM(plant_code)) AS plant_code,
        TRIM(plant_name) AS plant_name,
        TRIM(city) AS city,
        TRIM(state) AS state,
        TRIM(country) AS country,
        TRY_TO_NUMBER(daily_capacity_units) AS capacity,
        _batch_id,
        _source_file,
        _ingested_at
    FROM {{ source('raw', 'plant_master') }}
    WHERE NULLIF(TRIM(plant_code), '') IS NOT NULL
),
dedup AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY plant_code ORDER BY _ingested_at DESC) AS rn
    FROM src
)
SELECT
    plant_code,
    plant_name,
    city,
    state,
    country,
    capacity,
    _batch_id,
    _source_file,
    _ingested_at
FROM dedup
WHERE rn = 1
