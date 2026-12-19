WITH src AS (
    SELECT
        UPPER(TRIM(dealer_code)) AS dealer_code,
        TRIM(dealer_name) AS dealer_name,
        TRIM(region) AS region,
        TRIM(city) AS city,
        TRIM(state) AS state,
        _batch_id,
        _source_file,
        _ingested_at
    FROM {{ source('raw', 'dealer_master') }}
    WHERE NULLIF(TRIM(dealer_code), '') IS NOT NULL
),
dedup AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY dealer_code ORDER BY _ingested_at DESC) AS rn
    FROM src
)
SELECT
    dealer_code,
    dealer_name,
    region,
    city,
    state,
    _batch_id,
    _source_file,
    _ingested_at
FROM dedup
WHERE rn = 1
