-- Production Reconciliation: Silver active records vs Gold Fact_Production
WITH silver AS (
    SELECT
        COUNT(*) AS silver_valid_count,
        SUM(units_produced) AS silver_units,
        ROUND(SUM(actual_hours), 2) AS silver_actual_hours
    FROM {{ ref('stg_production_orders_cdc') }}
    WHERE is_deleted = FALSE
),
gold AS (
    SELECT
        COUNT(*) AS gold_count,
        SUM(units_produced) AS gold_units,
        ROUND(SUM(actual_hours), 2) AS gold_actual_hours
    FROM {{ ref('fact_production') }}
    WHERE is_deleted = FALSE
),
qnt AS (
    SELECT COUNT(*) AS quarantine_count FROM {{ ref('qnt_production_orders') }}
)
SELECT
    '{{ var("active_batch", "ALL") }}' AS active_batch,
    s.silver_valid_count,
    g.gold_count,
    (s.silver_valid_count - g.gold_count) AS count_variance,
    s.silver_units,
    g.gold_units,
    s.silver_actual_hours,
    g.gold_actual_hours,
    q.quarantine_count,
    CASE WHEN s.silver_valid_count = g.gold_count AND s.silver_units = g.gold_units THEN 'PASS' ELSE 'FAIL' END AS recon_status
FROM silver s
CROSS JOIN gold g
CROSS JOIN qnt q
