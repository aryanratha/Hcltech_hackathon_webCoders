{% macro normalize_vin(column_name) -%}
    UPPER(REGEXP_REPLACE(TRIM(COALESCE({{ column_name }}, '')), '\\s+', ''))
{%- endmacro %}

{% macro is_valid_vin(column_name) -%}
    (LENGTH({{ normalize_vin(column_name) }}) = 17
     AND REGEXP_LIKE({{ normalize_vin(column_name) }}, '^[A-Z0-9]{17}$'))
{%- endmacro %}
