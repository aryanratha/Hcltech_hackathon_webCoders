{% macro apply_cdc_deletes(target_relation, key_cols) %}
    {%- if var('cdc_delete_mode', 'physical') == 'physical' -%}
        DELETE FROM {{ target_relation }} WHERE is_deleted = TRUE;
    {%- endif -%}
{% endmacro %}
