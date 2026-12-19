-- Production-to-Sale Lead Time per sold VIN
-- Uses ROW_NUMBER() to keep only the first completed sale per VIN and avoid double-counting returned/resold VINs.
WITH first_sale AS (
    SELECT
        f.vin,
        f.vehicle_key,
        f.dealer_key,
        f.invoice_id,
        f.invoice_date,
        f.net_sales_amount,
        ROW_NUMBER() OVER (PARTITION BY f.vin ORDER BY f.invoice_date ASC, f.invoice_id ASC) AS rn
    FROM {{ ref('fact_sales') }} f
    WHERE f.is_deleted = FALSE
      AND f.units_sold > 0
),
latest_prod AS (
    SELECT
        p.vin,
        p.plant_key,
        p.production_order_id,
        p.completion_date,
        ROW_NUMBER() OVER (PARTITION BY p.vin ORDER BY p.completion_date DESC, p.production_order_id DESC) AS rn
    FROM {{ ref('fact_production') }} p
    WHERE p.is_deleted = FALSE
      AND p.units_produced > 0
)
SELECT
    fs.vin,
    dv.model_name,
    dv.variant,
    dp.plant_name,
    dl.dealer_name,
    dl.region,
    lp.production_order_id,
    lp.completion_date,
    fs.invoice_id,
    fs.invoice_date,
    DATEDIFF('day', lp.completion_date, fs.invoice_date) AS lead_time_days,
    fs.net_sales_amount
FROM first_sale fs
JOIN latest_prod lp
    ON fs.vin = lp.vin AND lp.rn = 1
JOIN {{ ref('dim_vehicle') }} dv ON fs.vehicle_key = dv.vehicle_key
JOIN {{ ref('dim_plant') }} dp ON lp.plant_key = dp.plant_key
JOIN {{ ref('dim_dealer') }} dl ON fs.dealer_key = dl.dealer_key
WHERE fs.rn = 1
