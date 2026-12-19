-- Parses raw JSON quality inspection records and aggregates strictly to
-- (production_order_id, vin) grain so joining to Fact_Production never duplicates measures.
WITH flattened AS (
    SELECT
        UPPER(TRIM(raw_payload:inspection_id::STRING)) AS inspection_id,
        UPPER(TRIM(raw_payload:production_order_id::STRING)) AS production_order_id,
        {{ normalize_vin('raw_payload:vin::STRING') }} AS vin,
        UPPER(COALESCE(NULLIF(TRIM(raw_payload:defect_code::STRING), ''), 'NONE')) AS defect_code,
        COALESCE(TRY_TO_NUMBER(raw_payload:defect_count::STRING), 0) AS defect_count,
        COALESCE(TRY_TO_DOUBLE(raw_payload:rework_hours::STRING), 0.0) AS rework_hours,
        TRIM(raw_payload:inspection_outcome::STRING) AS inspection_outcome,
        TRIM(raw_payload:inspector_notes::STRING) AS inspector_notes,
        TRY_TO_TIMESTAMP_NTZ(raw_payload:inspection_timestamp::STRING) AS inspection_timestamp,
        _batch_id,
        _ingested_at
    FROM {{ source('raw', 'quality_inspections') }}
    WHERE {{ is_valid_vin('raw_payload:vin::STRING') }}
      AND NULLIF(TRIM(raw_payload:production_order_id::STRING), '') IS NOT NULL
),
ranked_defect AS (
    SELECT
        production_order_id,
        vin,
        defect_code AS primary_defect_code,
        ROW_NUMBER() OVER (
            PARTITION BY production_order_id, vin
            ORDER BY defect_count DESC, rework_hours DESC, inspection_timestamp DESC
        ) AS rn
    FROM flattened
),
agg AS (
    SELECT
        production_order_id,
        vin,
        SUM(defect_count) AS defect_count,
        SUM(rework_hours) AS rework_hours,
        CASE
            WHEN SUM(rework_hours) = 0 AND SUM(defect_count) = 0 THEN 1
            ELSE 0
        END AS first_pass_flag,
        MAX(inspection_timestamp) AS last_inspection_ts
    FROM flattened
    GROUP BY production_order_id, vin
)
SELECT
    a.production_order_id,
    a.vin,
    a.defect_count,
    a.rework_hours,
    COALESCE(r.primary_defect_code, 'NONE') AS primary_defect_code,
    a.first_pass_flag,
    a.last_inspection_ts
FROM agg a
LEFT JOIN ranked_defect r
    ON a.production_order_id = r.production_order_id
   AND a.vin = r.vin
   AND r.rn = 1
