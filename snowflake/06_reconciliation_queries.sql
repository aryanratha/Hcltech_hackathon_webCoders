-- =============================================================================
-- ABC Motors | Cloud Data Engineering Platform
-- Script 06: Source-to-Target Reconciliation & Core KPI Verification
-- =============================================================================

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE ABC_MOTORS_WH;
USE DATABASE ABC_MOTORS_DB;

-- 1. Verify Gold layer contains EXACTLY 5 dimensions and 2 facts
SELECT TABLE_NAME, TABLE_TYPE, ROW_COUNT
FROM ABC_MOTORS_DB.INFORMATION_SCHEMA.TABLES
WHERE TABLE_SCHEMA = 'MARTS'
ORDER BY TABLE_NAME;

-- 2. Day-over-day CDC reconciliation
SELECT * FROM ANALYTICS.RECON_CDC_DAILY ORDER BY batch_id, source_entity;

-- 3. Production reconciliation (Source vs Silver vs Gold)
SELECT * FROM ANALYTICS.RECON_PRODUCTION;

-- 4. Sales reconciliation (Source vs Silver vs Gold + Monetary Totals)
SELECT * FROM ANALYTICS.RECON_SALES ORDER BY invoice_date, currency;

-- 5. Manufacturing Efficiency & Quality KPIs
SELECT
    SUM(units_produced) AS production_volume,
    ROUND(SUM(CASE WHEN units_produced > 0 THEN actual_hours ELSE 0 END)
          / NULLIF(SUM(CASE WHEN units_produced > 0 THEN units_produced ELSE 0 END), 0), 2) AS avg_mfg_hours,
    ROUND(100.0 * SUM(first_pass_flag) / NULLIF(COUNT(*), 0), 2) AS first_pass_yield_pct,
    ROUND(100.0 * SUM(defect_count) / NULLIF(SUM(units_produced), 0), 2) AS defects_per_100_vehicles,
    ROUND(SUM(rework_hours) / NULLIF(SUM(units_produced), 0), 2) AS rework_hours_per_vehicle
FROM MARTS.FACT_PRODUCTION;

-- 6. Sales & Distribution KPIs
SELECT
    SUM(units_sold) AS total_vehicles_sold,
    SUM(gross_amount) AS gross_revenue,
    SUM(discount_amount) AS total_discount,
    SUM(net_sales_amount) AS net_revenue,
    ROUND(SUM(CASE WHEN units_sold > 0 THEN net_sales_amount ELSE 0 END)
          / NULLIF(SUM(CASE WHEN units_sold > 0 THEN units_sold ELSE 0 END), 0), 2) AS avg_selling_price,
    ROUND(100.0 * SUM(discount_amount) / NULLIF(SUM(gross_amount), 0), 2) AS discount_rate_pct
FROM MARTS.FACT_SALES;

-- 7. Production-to-Sale Lead Time (no double counting returned/resold VINs)
SELECT
    ROUND(AVG(lead_time_days), 2) AS avg_lead_time_days,
    MIN(lead_time_days) AS min_lead_time_days,
    MAX(lead_time_days) AS max_lead_time_days,
    COUNT(*) AS sold_vins_matched
FROM ANALYTICS.KPI_PRODUCTION_TO_SALE_LEAD_TIME;
