WITH src AS (
    SELECT
        UPPER(TRIM(model_code)) AS model_code,
        TRIM(model_name) AS model_name,
        TRIM(body_type) AS body_type,
        TRIM(engine_type) AS engine_type,
        TRIM(fuel_type) AS fuel_type,
        _batch_id,
        _source_file,
        _ingested_at
    FROM {{ source('raw', 'model_catalog') }}
    WHERE NULLIF(TRIM(model_code), '') IS NOT NULL
),
dedup AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY model_code ORDER BY _ingested_at DESC) AS rn
    FROM src
)
SELECT
    model_code,
    model_name,
    body_type,
    engine_type,
    fuel_type,
    _batch_id,
    _source_file,
    _ingested_at
FROM dedup
WHERE rn = 1
