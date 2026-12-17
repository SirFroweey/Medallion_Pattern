{#- Raw -> Bronze for one entity's extraction batch. Rebuilding a batch replaces its rows. -#}
{{ config(
    materialized='incremental',
    incremental_strategy='append',
    tags=['bronze'],
    partitioned_by=['object_id', 'partition_day'],
    pre_hook="{{ delete_lakehouse_batch(this) }}"
) }}

{% set fields = bronze_fields() %}
{% set aliases = var('bronze_columns', {}) %}
{#- Lakehouse runs always pass partition_day; the default only lets other targets parse this file. -#}
{% set day = var('partition_day', '') %}

SELECT
    '{{ var("object_id") }}' AS object_id,
    '{{ var("batch_id") }}' AS batch_id,
    DATE '{{ day }}' AS partition_day,
    {% for name, dtype in fields.items() %}
    {% set source_column = aliases.get(name, name) %}
    {% set typed = "CAST(json_extract_scalar(payload, '$." ~ source_column ~ "') AS " ~ dtype ~ ")" if source_column is not none else none %}
    {{ normalize_bronze_field(name, dtype, typed) }} AS {{ name }}{{ "," if not loop.last }}
    {% endfor %}
FROM {{ source('lakehouse', 'raw_rows') }}
WHERE tenant_id = '{{ var("tenant_id") }}'
  AND object_id = '{{ var("object_id") }}'
  AND "year" = '{{ day[0:4] }}' AND "month" = '{{ day[5:7] }}' AND "day" = '{{ day[8:10] }}'
  AND batch_id = '{{ var("batch_id") }}'
  AND TRIM(payload) <> ''
