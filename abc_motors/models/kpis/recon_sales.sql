-- Sales Reconciliation: Silver active invoice-lines & monetary totals vs Gold Fact_Sales
WITH silver AS (
    SELECT
        invoice_date,
        currency,
        COUNT(*) AS silver_line_count,
        SUM(gross_amount) AS silver_gross_amount,
        SUM(discount_amount) AS silver_discount_amount,
        SUM(net_sales_amount) AS silver_net_sales_amount
    FROM {{ ref('stg_dealer_sales') }}
    WHERE is_deleted = FALSE
    GROUP BY 1, 2
),
gold AS (
    SELECT
        invoice_date,
        currency,
        COUNT(*) AS gold_line_count,
        SUM(gross_amount) AS gold_gross_amount,
        SUM(discount_amount) AS gold_discount_amount,
        SUM(net_sales_amount) AS gold_net_sales_amount
    FROM {{ ref('fact_sales') }}
    WHERE is_deleted = FALSE
    GROUP BY 1, 2
)
SELECT
    COALESCE(s.invoice_date, g.invoice_date) AS invoice_date,
    COALESCE(s.currency, g.currency) AS currency,
    COALESCE(s.silver_line_count, 0) AS silver_line_count,
    COALESCE(g.gold_line_count, 0) AS gold_line_count,
    COALESCE(s.silver_line_count, 0) - COALESCE(g.gold_line_count, 0) AS count_variance,
    COALESCE(s.silver_net_sales_amount, 0) AS silver_net_sales_amount,
    COALESCE(g.gold_net_sales_amount, 0) AS gold_net_sales_amount,
    COALESCE(s.silver_net_sales_amount, 0) - COALESCE(g.gold_net_sales_amount, 0) AS amount_variance,
    CASE
        WHEN COALESCE(s.silver_line_count, 0) = COALESCE(g.gold_line_count, 0)
         AND ABS(COALESCE(s.silver_net_sales_amount, 0) - COALESCE(g.gold_net_sales_amount, 0)) <= 0.01
        THEN 'PASS'
        ELSE 'FAIL'
    END AS recon_status
FROM silver s
FULL OUTER JOIN gold g
    ON s.invoice_date = g.invoice_date
   AND s.currency = g.currency
ORDER BY 1, 2
