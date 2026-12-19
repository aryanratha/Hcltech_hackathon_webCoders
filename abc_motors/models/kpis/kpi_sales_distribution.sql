-- Sales & Distribution KPIs by Month, Model, Dealer, and Region
SELECT
    d.year,
    d.month,
    d.full_date AS invoice_date,
    v.model_code,
    v.model_name,
    v.fuel_type,
    dl.dealer_code,
    dl.dealer_name,
    dl.region,
    f.currency,
    SUM(f.units_sold) AS total_vehicles_sold,
    SUM(f.gross_amount) AS gross_revenue,
    SUM(f.discount_amount) AS total_discount,
    SUM(f.net_sales_amount) AS net_revenue,
    SUM(f.net_sales_amount_inr) AS net_revenue_inr,
    ROUND(
        SUM(CASE WHEN f.units_sold > 0 THEN f.net_sales_amount ELSE 0 END)
        / NULLIF(SUM(CASE WHEN f.units_sold > 0 THEN f.units_sold ELSE 0 END), 0),
        2
    ) AS average_selling_price,
    ROUND(100.0 * SUM(f.discount_amount) / NULLIF(SUM(f.gross_amount), 0), 2) AS discount_rate_pct
FROM {{ ref('fact_sales') }} f
JOIN {{ ref('dim_date') }} d ON f.date_key = d.date_key
JOIN {{ ref('dim_vehicle') }} v ON f.vehicle_key = v.vehicle_key
JOIN {{ ref('dim_dealer') }} dl ON f.dealer_key = dl.dealer_key
WHERE f.is_deleted = FALSE
GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10
