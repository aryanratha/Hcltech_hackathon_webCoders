-- Day-over-day CDC Reconciliation: counts of inserted, updated, deleted, and quarantined records
WITH prod_cdc AS (
    SELECT
        UPPER(TRIM(batch_id)) AS batch_id,
        'FACT_PRODUCTION' AS source_entity,
        COUNT_IF(UPPER(TRIM(operation)) = 'INSERT') AS inserted_count,
        COUNT_IF(UPPER(TRIM(operation)) = 'UPDATE') AS updated_count,
        COUNT_IF(UPPER(TRIM(operation)) = 'DELETE') AS deleted_count
    FROM {{ source('raw', 'production_incremental_cdc') }}
    GROUP BY 1
),
prod_d1 AS (
    SELECT
        'DAY1' AS batch_id,
        'FACT_PRODUCTION' AS source_entity,
        COUNT_IF(UPPER(TRIM(status)) = 'COMPLETED') AS inserted_count,
        0 AS updated_count,
        0 AS deleted_count
    FROM {{ source('raw', 'production_orders_cdc') }}
),
sales_cdc AS (
    SELECT
        UPPER(TRIM(batch_id)) AS batch_id,
        'FACT_SALES' AS source_entity,
        COUNT_IF(UPPER(TRIM(operation)) = 'INSERT') AS inserted_count,
        COUNT_IF(UPPER(TRIM(operation)) = 'UPDATE') AS updated_count,
        COUNT_IF(UPPER(TRIM(operation)) = 'DELETE') AS deleted_count
    FROM {{ source('raw', 'sales_incremental_cdc') }}
    GROUP BY 1
),
sales_d1 AS (
    SELECT
        'DAY1' AS batch_id,
        'FACT_SALES' AS source_entity,
        COUNT(*) AS inserted_count,
        0 AS updated_count,
        0 AS deleted_count
    FROM {{ source('raw', 'dealer_sales') }}
),
qnt AS (
    SELECT UPPER(TRIM(batch_id)) AS batch_id, 'FACT_PRODUCTION' AS source_entity, COUNT(*) AS quarantined_count
    FROM {{ ref('qnt_production_orders') }}
    GROUP BY 1
    UNION ALL
    SELECT UPPER(TRIM(batch_id)) AS batch_id, 'FACT_SALES' AS source_entity, COUNT(*) AS quarantined_count
    FROM {{ ref('qnt_dealer_sales') }}
    GROUP BY 1
),
combined AS (
    SELECT * FROM prod_d1
    UNION ALL SELECT * FROM prod_cdc
    UNION ALL SELECT * FROM sales_d1
    UNION ALL SELECT * FROM sales_cdc
)
SELECT
    c.batch_id,
    c.source_entity,
    c.inserted_count,
    c.updated_count,
    c.deleted_count,
    COALESCE(q.quarantined_count, 0) AS quarantined_count
FROM combined c
LEFT JOIN qnt q
    ON c.batch_id = q.batch_id
   AND c.source_entity = q.source_entity
ORDER BY c.batch_id, c.source_entity
