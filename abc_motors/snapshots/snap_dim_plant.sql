{% snapshot snap_dim_plant %}
{{
    config(
      target_schema='SNAPSHOTS',
      unique_key='plant_code',
      strategy='check',
      check_cols=['plant_name', 'city', 'state', 'country', 'capacity'],
    )
}}

SELECT
    plant_code,
    plant_name,
    city,
    state,
    country,
    capacity
FROM {{ ref('stg_plant_master') }}

{% endsnapshot %}
