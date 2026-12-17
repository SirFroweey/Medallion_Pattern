{{ config(
    materialized='table',
    tags=['bronze'],
    post_hook=export_parquet(this, var('output_path') ~ '/' ~ var('bronze_file'))
) }}

{% set fields = bronze_fields() %}
{% set aliases = var('bronze_columns', {}) %}

WITH typed AS (
    SELECT *
    FROM read_json(
        '{{ var("input_path") | replace("'", "''") }}',
        format = '{{ var("input_format", "array") }}',
        columns = {
            {% for name, dtype in fields.items() if aliases.get(name, name) is not none %}
            '{{ aliases.get(name, name) }}': '{{ dtype }}'{{ "," if not loop.last }}
            {% endfor %}
        }
    )
)

SELECT
    {% for name, dtype in fields.items() %}
    {% set source_column = aliases.get(name, name) %}
    {{ normalize_bronze_field(name, dtype, adapter.quote(source_column) if source_column is not none else none) }} AS {{ adapter.quote(name) }}{{ "," if not loop.last }}
    {% endfor %}
FROM typed
{% if var('input_is_empty', false) %}
WHERE FALSE
{% endif %}
