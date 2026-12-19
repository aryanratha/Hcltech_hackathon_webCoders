-- Gold Conformed Dimension 2/5: Dim_Vehicle (includes -1 Unknown member for late-arriving VINs)
SELECT
    -1 AS vehicle_key,
    'UNKNOWN' AS vin,
    'UNKNOWN' AS model_code,
    'Unknown' AS model_name,
    'Unknown' AS body_type,
    'Unknown' AS variant,
    'Unknown' AS engine_type,
    'Unknown' AS fuel_type,
    0 AS model_year

UNION ALL

SELECT
    {{ deterministic_key('v.vin') }} AS vehicle_key,
    v.vin,
    v.model_code,
    COALESCE(m.model_name, 'Unknown') AS model_name,
    COALESCE(m.body_type, 'Unknown') AS body_type,
    v.variant,
    COALESCE(v.engine_type, m.engine_type, 'Unknown') AS engine_type,
    COALESCE(v.fuel_type, m.fuel_type, 'Unknown') AS fuel_type,
    v.model_year
FROM {{ ref('stg_vehicle_master') }} v
LEFT JOIN {{ ref('stg_model_catalog') }} m
    ON v.model_code = m.model_code
