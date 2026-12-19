-- Gold Fact Table 1/2: Fact_Production
-- Grain: One row per (production_order_id, vin)
-- Strategy: Incremental MERGE with deterministic business keys, late-arriving
-- dimension fallback (-1), and configurable physical/soft CDC DELETE handling.
{{
    config(
        materialized='incremental',
        unique_key=['production_order_id', 'vin'],
        incremental_strategy='merge',
        post_hook="{{ apply_cdc_deletes(this, ['production_order_id', 'vin']) }}"
    )
}}

WITH src AS (
    SELECT *
    FROM {{ ref('stg_production_orders_cdc') }}
    {% if is_incremental() %}
        WHERE _change_timestamp >= (
            SELECT COALESCE(MAX(_change_timestamp), TO_TIMESTAMP_NTZ('1900-01-01'))
            FROM {{ this }}
        )
    {% endif %}
)
SELECT
    COALESCE(dd.date_key, -1) AS date_key,
    COALESCE(dv.vehicle_key, -1) AS vehicle_key,
    COALESCE(dp.plant_key, -1) AS plant_key,
    COALESCE(df.defect_key, -1) AS defect_key,
    s.production_order_id,
    s.vin,
    s.completion_date,
    s.units_produced,
    s.standard_hours,
    s.actual_hours,
    s.rework_hours,
    s.defect_count,
    s.first_pass_flag,
    s.cycle_time_hours,
    s.last_operation,
    s.is_deleted,
    s._batch_id,
    s._change_timestamp,
    CURRENT_TIMESTAMP() AS _loaded_at
FROM src s
LEFT JOIN {{ ref('dim_date') }} dd
    ON s.completion_date = dd.full_date
LEFT JOIN {{ ref('dim_vehicle') }} dv
    ON s.vin = dv.vin
LEFT JOIN {{ ref('dim_plant') }} dp
    ON s.plant_code = dp.plant_code
LEFT JOIN {{ ref('dim_defect') }} df
    ON UPPER(COALESCE(NULLIF(TRIM(s.primary_defect_code), ''), 'NONE')) = df.defect_code
{% if not is_incremental() and var('cdc_delete_mode', 'physical') == 'physical' %}
WHERE s.is_deleted = FALSE
{% endif %}
