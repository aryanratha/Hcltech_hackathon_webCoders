-- Fails if any non-unknown Dim_Vehicle record has a VIN != 17 alphanumeric characters
SELECT
    vehicle_key,
    vin
FROM {{ ref('dim_vehicle') }}
WHERE vehicle_key <> -1
  AND (LENGTH(vin) <> 17 OR NOT REGEXP_LIKE(vin, '^[A-Z0-9]{17}$'))
