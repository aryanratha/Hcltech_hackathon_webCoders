-- Manufacturing Efficiency & Quality KPIs by Date, Plant, and Model
SELECT
    d.full_date AS completion_date,
    d.year,
    d.month,
    p.plant_code,
    p.plant_name,
    v.model_code,
    v.model_name,
    v.fuel_type,
    df.defect_code AS primary_defect_code,
    df.defect_category,
    SUM(f.units_produced) AS production_volume,
    SUM(CASE WHEN f.units_produced > 0 THEN f.actual_hours ELSE 0 END) AS total_actual_hours,
    ROUND(
        SUM(CASE WHEN f.units_produced > 0 THEN f.actual_hours ELSE 0 END)
        / NULLIF(SUM(CASE WHEN f.units_produced > 0 THEN f.units_produced ELSE 0 END), 0),
        2
    ) AS avg_manufacturing_hours,
    ROUND(100.0 * SUM(f.first_pass_flag) / NULLIF(COUNT(*), 0), 2) AS first_pass_yield_pct,
    SUM(f.defect_count) AS total_defects,
    ROUND(100.0 * SUM(f.defect_count) / NULLIF(SUM(f.units_produced), 0), 2) AS defects_per_100_vehicles,
    SUM(f.rework_hours) AS total_rework_hours,
    ROUND(SUM(f.rework_hours) / NULLIF(SUM(f.units_produced), 0), 2) AS rework_hours_per_vehicle
FROM {{ ref('fact_production') }} f
JOIN {{ ref('dim_date') }} d ON f.date_key = d.date_key
JOIN {{ ref('dim_plant') }} p ON f.plant_key = p.plant_key
JOIN {{ ref('dim_vehicle') }} v ON f.vehicle_key = v.vehicle_key
JOIN {{ ref('dim_defect') }} df ON f.defect_key = df.defect_key
WHERE f.is_deleted = FALSE
GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10
