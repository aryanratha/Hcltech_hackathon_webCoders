-- Quarantines vehicle master records with invalid or missing 17-character VINs or duplicates
WITH tagged AS (
    SELECT
        vin,
        model_code,
        variant,
        engine_type,
        fuel_type,
        model_year,
        _batch_id,
        _source_file,
        _ingested_at,
        ROW_NUMBER() OVER (PARTITION BY {{ normalize_vin('vin') }} ORDER BY _ingested_at DESC) AS rn,
        CASE
            WHEN NULLIF(TRIM(vin), '') IS NULL THEN 'MISSING_VIN'
            WHEN NOT {{ is_valid_vin('vin') }} THEN 'INVALID_VIN_FORMAT'
            WHEN NULLIF(TRIM(model_code), '') IS NULL THEN 'MISSING_MODEL_CODE'
            ELSE NULL
        END AS quarantine_reason
    FROM {{ source('raw', 'vehicle_master') }}
)
SELECT
    vin,
    model_code,
    variant,
    engine_type,
    fuel_type,
    model_year,
    COALESCE(quarantine_reason, 'DUPLICATE_VIN') AS quarantine_reason,
    _batch_id,
    _source_file,
    CURRENT_TIMESTAMP() AS quarantined_at
FROM tagged
WHERE quarantine_reason IS NOT NULL OR rn > 1
