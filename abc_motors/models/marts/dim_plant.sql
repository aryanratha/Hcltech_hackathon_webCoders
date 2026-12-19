-- Gold Conformed Dimension 3/5: Dim_Plant (includes -1 Unknown member)
SELECT
    -1 AS plant_key,
    'UNKNOWN' AS plant_code,
    'Unknown Plant' AS plant_name,
    'Unknown' AS city,
    'Unknown' AS state,
    'Unknown' AS country,
    0 AS capacity

UNION ALL

SELECT
    {{ deterministic_key('plant_code') }} AS plant_key,
    plant_code,
    plant_name,
    city,
    state,
    country,
    capacity
FROM {{ ref('stg_plant_master') }}
