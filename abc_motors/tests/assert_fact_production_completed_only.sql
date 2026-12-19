-- Ensures Gold Fact_Production contains only valid active completed units (units_produced >= 0)
SELECT
    production_order_id,
    vin,
    units_produced
FROM {{ ref('fact_production') }}
WHERE is_deleted = FALSE
  AND units_produced <= 0
