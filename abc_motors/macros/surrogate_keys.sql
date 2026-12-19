{% macro deterministic_key(column_expr) -%}
    ABS(HASH({{ column_expr }}))
{%- endmacro %}

{% macro active_batch_filter(batch_col='batch_id') -%}
    {%- set b = var('active_batch', 'ALL') | upper -%}
    {%- if b == 'DAY1' -%}
        1 = 0
    {%- elif b == 'DAY2' -%}
        UPPER(TRIM({{ batch_col }})) IN ('DAY2')
    {%- elif b == 'DAY3' -%}
        UPPER(TRIM({{ batch_col }})) IN ('DAY2', 'DAY3')
    {%- else -%}
        1 = 1
    {%- endif -%}
{%- endmacro %}
