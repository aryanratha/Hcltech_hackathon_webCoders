-- Gold Fact Table 2/2: Fact_Sales
-- Grain: One row per (invoice_id, invoice_line_no)
-- Strategy: Incremental MERGE with deterministic business keys, late-arriving
-- dimension fallback (-1), FX standardization, and physical/soft CDC DELETE handling.
{{
    config(
        materialized='incremental',
        unique_key=['invoice_id', 'invoice_line_no'],
        incremental_strategy='merge',
        post_hook="{{ apply_cdc_deletes(this, ['invoice_id', 'invoice_line_no']) }}"
    )
}}

WITH src AS (
    SELECT *
    FROM {{ ref('stg_dealer_sales') }}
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
    COALESCE(dl.dealer_key, -1) AS dealer_key,
    s.invoice_id,
    s.invoice_line_no,
    s.vin,
    s.invoice_date,
    s.units_sold,
    s.gross_amount,
    s.discount_amount,
    s.net_sales_amount,
    s.currency,
    s.reporting_currency,
    s.fx_rate,
    s.net_sales_amount_inr,
    s.last_operation,
    s.is_deleted,
    s._batch_id,
    s._change_timestamp,
    CURRENT_TIMESTAMP() AS _loaded_at
FROM src s
LEFT JOIN {{ ref('dim_date') }} dd
    ON s.invoice_date = dd.full_date
LEFT JOIN {{ ref('dim_vehicle') }} dv
    ON s.vin = dv.vin
LEFT JOIN {{ ref('dim_dealer') }} dl
    ON s.dealer_code = dl.dealer_code
{% if not is_incremental() and var('cdc_delete_mode', 'physical') == 'physical' %}
WHERE s.is_deleted = FALSE
{% endif %}
