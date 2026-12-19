-- Gold Conformed Dimension 4/5: Dim_Dealer (includes -1 Unknown member)
SELECT
    -1 AS dealer_key,
    'UNKNOWN' AS dealer_code,
    'Unknown Dealer' AS dealer_name,
    'Unknown' AS region,
    'Unknown' AS city,
    'Unknown' AS state

UNION ALL

SELECT
    {{ deterministic_key('dealer_code') }} AS dealer_key,
    dealer_code,
    dealer_name,
    region,
    city,
    state
FROM {{ ref('stg_dealer_master') }}
