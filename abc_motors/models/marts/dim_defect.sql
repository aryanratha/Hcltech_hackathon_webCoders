-- Gold Conformed Dimension 5/5: Dim_Defect
-- Includes dedicated 'NONE' ("No Defect") member plus -1 Unknown fallback
SELECT
    -1 AS defect_key,
    'UNKNOWN' AS defect_code,
    'Unknown' AS defect_category,
    'Unknown' AS severity,
    'Late-arriving or unmapped defect code' AS defect_description

UNION ALL

SELECT
    {{ deterministic_key('UPPER(TRIM(defect_code))') }} AS defect_key,
    UPPER(TRIM(defect_code)) AS defect_code,
    TRIM(defect_category) AS defect_category,
    TRIM(severity) AS severity,
    TRIM(defect_description) AS defect_description
FROM {{ ref('defect_catalog') }}
WHERE UPPER(TRIM(defect_code)) <> 'UNKNOWN'
