-- Quarantines invalid or non-compliant production records (bad VIN, invalid CDC op, missing keys)
WITH base AS (
    SELECT
        'DAY1' AS batch_id,
        'INSERT' AS operation,
        production_order_id,
        vin,
        plant_code,
        actual_completion AS completion_date,
        units_produced,
        actual_hours,
        _source_file,
        _ingested_at,
        CASE
            WHEN NULLIF(TRIM(production_order_id), '') IS NULL THEN 'MISSING_PRODUCTION_ORDER_ID'
            WHEN NULLIF(TRIM(vin), '') IS NULL THEN 'MISSING_VIN'
            WHEN NOT {{ is_valid_vin('vin') }} THEN 'INVALID_VIN_FORMAT'
            WHEN UPPER(TRIM(status)) = 'COMPLETED' AND TRY_TO_DATE(actual_completion) IS NULL THEN 'MISSING_COMPLETION_DATE'
            WHEN UPPER(TRIM(status)) = 'COMPLETED' AND TRY_TO_NUMBER(units_produced) < 0 THEN 'NEGATIVE_UNITS'
            ELSE NULL
        END AS quarantine_reason
    FROM {{ source('raw', 'production_orders_cdc') }}

    UNION ALL

    SELECT
        batch_id,
        operation,
        production_order_id,
        vin,
        plant_code,
        completion_date,
        units_produced,
        actual_hours,
        _source_file,
        _ingested_at,
        CASE
            WHEN NULLIF(TRIM(production_order_id), '') IS NULL THEN 'MISSING_PRODUCTION_ORDER_ID'
            WHEN NULLIF(TRIM(vin), '') IS NULL THEN 'MISSING_VIN'
            WHEN NOT {{ is_valid_vin('vin') }} THEN 'INVALID_VIN_FORMAT'
            WHEN UPPER(TRIM(operation)) NOT IN ('INSERT', 'UPDATE', 'DELETE') THEN 'INVALID_CDC_OPERATION'
            WHEN TRY_TO_DATE(completion_date) IS NULL THEN 'INVALID_COMPLETION_DATE'
            ELSE NULL
        END AS quarantine_reason
    FROM {{ source('raw', 'production_incremental_cdc') }}
)
SELECT
    batch_id,
    operation,
    production_order_id,
    vin,
    plant_code,
    completion_date,
    units_produced,
    actual_hours,
    quarantine_reason,
    _source_file,
    CURRENT_TIMESTAMP() AS quarantined_at
FROM base
WHERE quarantine_reason IS NOT NULL
