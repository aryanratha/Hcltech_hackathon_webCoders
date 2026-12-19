-- Verifies Silver vs Gold row count & monetary reconciliation passes cleanly
SELECT *
FROM {{ ref('recon_production') }}
WHERE recon_status <> 'PASS'

UNION ALL

SELECT
    active_batch,
    silver_line_count,
    gold_line_count,
    count_variance,
    NULL, NULL, NULL, NULL, NULL,
    recon_status
FROM (
    SELECT
        '{{ var("active_batch", "ALL") }}' AS active_batch,
        silver_line_count,
        gold_line_count,
        count_variance,
        recon_status
    FROM {{ ref('recon_sales') }}
    WHERE recon_status <> 'PASS'
)
