-- Combines Day 1 dealer_sales with Day 2 / Day 3+ incremental CDC sales extracts
-- Applies deterministic deduplication by (invoice_id, invoice_line_no) ordered by latest change_timestamp
-- Enforces standardized FX conversion policy using seeds/fx_rates.csv
WITH day1_baseline AS (
    SELECT
        'DAY1' AS batch_id,
        COALESCE(TRY_TO_TIMESTAMP_NTZ(invoice_date), _ingested_at) AS change_timestamp,
        'INSERT' AS operation,
        UPPER(TRIM(invoice_id)) AS invoice_id,
        TRY_TO_NUMBER(invoice_line_no) AS invoice_line_no,
        {{ normalize_vin('vin') }} AS vin,
        UPPER(TRIM(dealer_code)) AS dealer_code,
        TRY_TO_DATE(invoice_date) AS invoice_date,
        TRY_TO_NUMBER(quantity) AS units_sold,
        TRY_TO_DECIMAL(gross_sales_amount, 18, 2) AS gross_amount,
        TRY_TO_DECIMAL(discount_amount, 18, 2) AS discount_amount,
        TRY_TO_DECIMAL(net_sales_amount, 18, 2) AS net_sales_amount,
        UPPER(COALESCE(NULLIF(TRIM(currency), ''), 'INR')) AS currency,
        FALSE AS is_deleted,
        _source_file,
        _ingested_at
    FROM {{ source('raw', 'dealer_sales') }}
    WHERE {{ is_valid_vin('vin') }}
      AND NULLIF(TRIM(invoice_id), '') IS NOT NULL
      AND TRY_TO_DATE(invoice_date) IS NOT NULL
      AND ABS((TRY_TO_DECIMAL(gross_sales_amount, 18, 2) - TRY_TO_DECIMAL(discount_amount, 18, 2))
              - TRY_TO_DECIMAL(net_sales_amount, 18, 2)) <= 0.01
),
incremental_cdc AS (
    SELECT
        UPPER(TRIM(batch_id)) AS batch_id,
        TRY_TO_TIMESTAMP_NTZ(change_timestamp) AS change_timestamp,
        UPPER(TRIM(operation)) AS operation,
        UPPER(TRIM(invoice_id)) AS invoice_id,
        TRY_TO_NUMBER(invoice_line_no) AS invoice_line_no,
        {{ normalize_vin('vin') }} AS vin,
        UPPER(TRIM(dealer_code)) AS dealer_code,
        TRY_TO_DATE(invoice_date) AS invoice_date,
        TRY_TO_NUMBER(units_sold) AS units_sold,
        TRY_TO_DECIMAL(gross_amount, 18, 2) AS gross_amount,
        TRY_TO_DECIMAL(discount_amount, 18, 2) AS discount_amount,
        TRY_TO_DECIMAL(net_sales_amount, 18, 2) AS net_sales_amount,
        UPPER(COALESCE(NULLIF(TRIM(currency), ''), 'INR')) AS currency,
        CASE WHEN UPPER(TRIM(operation)) = 'DELETE' THEN TRUE ELSE FALSE END AS is_deleted,
        _source_file,
        _ingested_at
    FROM {{ source('raw', 'sales_incremental_cdc') }}
    WHERE {{ is_valid_vin('vin') }}
      AND NULLIF(TRIM(invoice_id), '') IS NOT NULL
      AND UPPER(TRIM(operation)) IN ('INSERT', 'UPDATE', 'DELETE')
      AND {{ active_batch_filter('batch_id') }}
),
unioned AS (
    SELECT * FROM day1_baseline
    UNION ALL
    SELECT * FROM incremental_cdc
),
dedup AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY invoice_id, invoice_line_no
            ORDER BY change_timestamp DESC, _ingested_at DESC
        ) AS rn
    FROM unioned
)
SELECT
    d.invoice_id,
    d.invoice_line_no,
    d.vin,
    d.dealer_code,
    d.invoice_date,
    d.units_sold,
    d.gross_amount,
    d.discount_amount,
    (d.gross_amount - d.discount_amount) AS net_sales_amount,
    d.currency,
    '{{ var("reporting_currency", "INR") }}' AS reporting_currency,
    COALESCE(fx.fx_rate, 1.0) AS fx_rate,
    ROUND((d.gross_amount - d.discount_amount) * COALESCE(fx.fx_rate, 1.0), 2) AS net_sales_amount_inr,
    d.operation AS last_operation,
    d.is_deleted,
    d.batch_id AS _batch_id,
    d.change_timestamp AS _change_timestamp,
    d._source_file,
    d._ingested_at
FROM dedup d
LEFT JOIN {{ ref('fx_rates') }} fx
    ON d.currency = fx.source_currency
   AND fx.target_currency = '{{ var("reporting_currency", "INR") }}'
WHERE d.rn = 1
