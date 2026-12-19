-- Quarantines invalid sales invoice records (bad VIN, net sales mismatch, invalid CDC op, bad dates)
WITH base AS (
    SELECT
        'DAY1' AS batch_id,
        'INSERT' AS operation,
        invoice_id,
        invoice_line_no,
        vin,
        dealer_code,
        invoice_date,
        quantity AS units_sold,
        gross_sales_amount AS gross_amount,
        discount_amount,
        net_sales_amount,
        currency,
        _source_file,
        CASE
            WHEN NULLIF(TRIM(invoice_id), '') IS NULL THEN 'MISSING_INVOICE_ID'
            WHEN NULLIF(TRIM(vin), '') IS NULL THEN 'MISSING_VIN'
            WHEN NOT {{ is_valid_vin('vin') }} THEN 'INVALID_VIN_FORMAT'
            WHEN TRY_TO_DATE(invoice_date) IS NULL THEN 'INVALID_INVOICE_DATE'
            WHEN ABS((TRY_TO_DECIMAL(gross_sales_amount, 18, 2) - TRY_TO_DECIMAL(discount_amount, 18, 2))
                     - TRY_TO_DECIMAL(net_sales_amount, 18, 2)) > 0.01 THEN 'NET_SALES_FORMULA_MISMATCH'
            ELSE NULL
        END AS quarantine_reason
    FROM {{ source('raw', 'dealer_sales') }}

    UNION ALL

    SELECT
        batch_id,
        operation,
        invoice_id,
        invoice_line_no,
        vin,
        dealer_code,
        invoice_date,
        units_sold,
        gross_amount,
        discount_amount,
        net_sales_amount,
        currency,
        _source_file,
        CASE
            WHEN NULLIF(TRIM(invoice_id), '') IS NULL THEN 'MISSING_INVOICE_ID'
            WHEN NULLIF(TRIM(vin), '') IS NULL THEN 'MISSING_VIN'
            WHEN NOT {{ is_valid_vin('vin') }} THEN 'INVALID_VIN_FORMAT'
            WHEN UPPER(TRIM(operation)) NOT IN ('INSERT', 'UPDATE', 'DELETE') THEN 'INVALID_CDC_OPERATION'
            WHEN TRY_TO_DATE(invoice_date) IS NULL THEN 'INVALID_INVOICE_DATE'
            WHEN ABS((TRY_TO_DECIMAL(gross_amount, 18, 2) - TRY_TO_DECIMAL(discount_amount, 18, 2))
                     - TRY_TO_DECIMAL(net_sales_amount, 18, 2)) > 0.01 THEN 'NET_SALES_FORMULA_MISMATCH'
            ELSE NULL
        END AS quarantine_reason
    FROM {{ source('raw', 'sales_incremental_cdc') }}
)
SELECT
    batch_id,
    operation,
    invoice_id,
    invoice_line_no,
    vin,
    dealer_code,
    invoice_date,
    units_sold,
    gross_amount,
    discount_amount,
    net_sales_amount,
    currency,
    quarantine_reason,
    _source_file,
    CURRENT_TIMESTAMP() AS quarantined_at
FROM base
WHERE quarantine_reason IS NOT NULL
