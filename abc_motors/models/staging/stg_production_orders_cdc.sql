-- Combines Day 1 baseline completed production orders with incremental CDC batches (Day 2, Day 3+)
-- Applies deterministic deduplication by (production_order_id, vin) ordered by latest change_timestamp.
WITH day1_baseline AS (
    SELECT
        'DAY1' AS batch_id,
        COALESCE(TRY_TO_TIMESTAMP_NTZ(p.actual_completion), p._ingested_at) AS change_timestamp,
        'INSERT' AS operation,
        UPPER(TRIM(p.production_order_id)) AS production_order_id,
        {{ normalize_vin('p.vin') }} AS vin,
        UPPER(TRIM(p.plant_code)) AS plant_code,
        TRY_TO_TIMESTAMP_NTZ(p.planned_start) AS planned_start,
        TRY_TO_TIMESTAMP_NTZ(p.planned_completion) AS planned_completion,
        TRY_TO_TIMESTAMP_NTZ(p.actual_start) AS actual_start,
        TRY_TO_TIMESTAMP_NTZ(p.actual_completion) AS actual_completion,
        TRY_TO_DATE(p.actual_completion) AS completion_date,
        TRIM(p.status) AS status,
        TRY_TO_NUMBER(p.units_produced) AS units_produced,
        TRY_TO_DOUBLE(p.standard_hours) AS standard_hours,
        TRY_TO_DOUBLE(p.actual_hours) AS actual_hours,
        COALESCE(q.rework_hours, 0.0) AS rework_hours,
        COALESCE(q.defect_count, 0) AS defect_count,
        UPPER(COALESCE(q.primary_defect_code, 'NONE')) AS primary_defect_code,
        COALESCE(q.first_pass_flag, 1) AS first_pass_flag,
        FALSE AS is_deleted,
        p._source_file,
        p._ingested_at
    FROM {{ source('raw', 'production_orders_cdc') }} p
    LEFT JOIN {{ ref('stg_quality_inspections') }} q
        ON UPPER(TRIM(p.production_order_id)) = q.production_order_id
       AND {{ normalize_vin('p.vin') }} = q.vin
    WHERE {{ is_valid_vin('p.vin') }}
      AND UPPER(TRIM(p.status)) = 'COMPLETED'
      AND TRY_TO_DATE(p.actual_completion) IS NOT NULL
),
incremental_cdc AS (
    SELECT
        UPPER(TRIM(c.batch_id)) AS batch_id,
        TRY_TO_TIMESTAMP_NTZ(c.change_timestamp) AS change_timestamp,
        UPPER(TRIM(c.operation)) AS operation,
        UPPER(TRIM(c.production_order_id)) AS production_order_id,
        {{ normalize_vin('c.vin') }} AS vin,
        UPPER(TRIM(c.plant_code)) AS plant_code,
        CAST(NULL AS TIMESTAMP_NTZ) AS planned_start,
        CAST(NULL AS TIMESTAMP_NTZ) AS planned_completion,
        CAST(NULL AS TIMESTAMP_NTZ) AS actual_start,
        CAST(NULL AS TIMESTAMP_NTZ) AS actual_completion,
        TRY_TO_DATE(c.completion_date) AS completion_date,
        CASE WHEN UPPER(TRIM(c.operation)) = 'DELETE' THEN 'Cancelled' ELSE 'Completed' END AS status,
        TRY_TO_NUMBER(c.units_produced) AS units_produced,
        CAST(NULL AS DOUBLE) AS standard_hours,
        TRY_TO_DOUBLE(c.actual_hours) AS actual_hours,
        COALESCE(TRY_TO_DOUBLE(c.rework_hours), 0.0) AS rework_hours,
        COALESCE(TRY_TO_NUMBER(c.defect_count), 0) AS defect_count,
        UPPER(COALESCE(NULLIF(TRIM(c.primary_defect_code), ''), 'NONE')) AS primary_defect_code,
        COALESCE(TRY_TO_NUMBER(c.first_pass_flag), CASE WHEN COALESCE(TRY_TO_DOUBLE(c.rework_hours), 0) = 0 THEN 1 ELSE 0 END) AS first_pass_flag,
        CASE WHEN UPPER(TRIM(c.operation)) = 'DELETE' THEN TRUE ELSE FALSE END AS is_deleted,
        c._source_file,
        c._ingested_at
    FROM {{ source('raw', 'production_incremental_cdc') }} c
    WHERE {{ is_valid_vin('c.vin') }}
      AND UPPER(TRIM(c.operation)) IN ('INSERT', 'UPDATE', 'DELETE')
      AND {{ active_batch_filter('c.batch_id') }}
),
unioned AS (
    SELECT * FROM day1_baseline
    UNION ALL
    SELECT * FROM incremental_cdc
),
dedup AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY production_order_id, vin
            ORDER BY change_timestamp DESC, _ingested_at DESC
        ) AS rn
    FROM unioned
)
SELECT
    production_order_id,
    vin,
    plant_code,
    planned_start,
    planned_completion,
    actual_start,
    actual_completion,
    completion_date,
    status,
    units_produced,
    standard_hours,
    actual_hours,
    rework_hours,
    defect_count,
    primary_defect_code,
    first_pass_flag,
    CASE
        WHEN actual_start IS NOT NULL AND actual_completion IS NOT NULL
        THEN DATEDIFF('minute', actual_start, actual_completion) / 60.0
        ELSE NULL
    END AS cycle_time_hours,
    operation AS last_operation,
    is_deleted,
    batch_id AS _batch_id,
    change_timestamp AS _change_timestamp,
    _source_file,
    _ingested_at
FROM dedup
WHERE rn = 1
