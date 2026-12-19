{% snapshot snap_dim_dealer %}
{{
    config(
      target_schema='SNAPSHOTS',
      unique_key='dealer_code',
      strategy='check',
      check_cols=['dealer_name', 'region', 'city', 'state'],
    )
}}

SELECT
    dealer_code,
    dealer_name,
    region,
    city,
    state
FROM {{ ref('stg_dealer_master') }}

{% endsnapshot %}
