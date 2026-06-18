{%macro automated_model(source_name, table_name,unique_key_col)%}

{{log('source_name:' ~source_name)}}
{{log('table_name:' ~table_name)}}

{#- Gather columns from Snowflake metadata -#}
{% set source_relation = api.Relation.create(source_name, 'dbo',table_name) %}
{{log('source_relation:' ~source_relation)}}

{% set columns = adapter.get_columns_in_relation(source_relation) %}
{{log('columns:' ~columns)}}


{# 1. Define the config block #}
{% set sql_header_block %}
{{ '{{ config(' }}
    materialized='incremental',
    unique_key='{{ unique_key_col }}'
{{ ')' }} }}
{% endset %}

{{
    log(
        sql_header_block 
        ,info=true)
}}

{% set sub_header_block %}

WITH source_data AS (
    SELECT * FROM {{ '{{' }} source('{{ source_name }}', '{{ table_name }}') {{ '}}' }}
),

final AS (
    SELECT
    {%- for col in columns %}
        {{ col.name | lower }}{% if not loop.last %},{% endif %}
    {%- endfor %}
    FROM source_data
)

SELECT * FROM final

{% endset %}

{{
    log(
        sub_header_block 
        ,info=true)
}}





{% endmacro %}