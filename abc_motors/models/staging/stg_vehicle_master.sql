WITH src AS (
    SELECT
        {{ normalize_vin('vin') }} AS vin,
        UPPER(TRIM(model_code)) AS model_code,
        TRIM(variant) AS variant,
        TRIM(engine_type) AS engine_type,
        TRIM(fuel_type) AS fuel_type,
        TRY_TO_NUMBER(model_year) AS model_year,
        _batch_id,
        _source_file,
        _ingested_at
    FROM {{ source('raw', 'vehicle_master') }}
    WHERE {{ is_valid_vin('vin') }}
),
dedup AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY vin ORDER BY _ingested_at DESC) AS rn
    FROM src
)
SELECT
    vin,
    model_code,
    variant,
    engine_type,
    fuel_type,
    model_year,
    _batch_id,
    _source_file,
    _ingested_at
FROM dedup
WHERE rn = 1
