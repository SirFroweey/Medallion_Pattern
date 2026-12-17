{# Helpers for the Athena lakehouse target. Run variables are validated in Python before dbt starts. #}

{# Each tenant gets its own Glue database: <athena database>_<tenant>. Python resolves the same name. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ target.schema }}_{{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}

{# One entity's extraction batch, as Bronze rows. #}
{% macro lakehouse_bronze_batch() -%}
(
    SELECT customer_id, name, email, address, order_id, amount
    FROM {{ ref('bronze_rows') }}
    WHERE object_id = '{{ var("object_id") }}' AND batch_id = '{{ var("batch_id") }}'
)
{%- endmacro %}

{# Make a Bronze rebuild of the same batch replace its rows instead of appending duplicates. #}
{% macro delete_lakehouse_batch(relation) -%}
    {%- if load_relation(relation) is not none -%}
        DELETE FROM {{ relation }}
        WHERE object_id = '{{ var("object_id") }}' AND batch_id = '{{ var("batch_id") }}'
    {%- else -%}
        SELECT 1
    {%- endif -%}
{%- endmacro %}

{# Columns the consumer uses to find Silver rows it has not loaded yet. #}
{% macro silver_audit_columns() -%}
    CAST(from_iso8601_timestamp('{{ var("ingested_at") }}') AS TIMESTAMP(6)) AS _ingested_at,
    '{{ var("silver_run_id") }}' AS _silver_run_id
{%- endmacro %}

{# When the batch is a complete source snapshot, add Silver rows it no longer contains, marked as deleted.
   An empty batch deletes nothing: a source that suddenly returns no rows is more likely broken than empty. #}
{% macro union_deleted_rows(batch, keys, values) -%}
    {%- if is_incremental() and var('complete_snapshot', false) %}
    UNION ALL
    SELECT existing.object_id, {% for column in keys + values %}existing.{{ column }}, {% endfor %}TRUE AS _deleted
    FROM {{ this }} AS existing
    WHERE existing.object_id = '{{ var("object_id") }}'
      AND NOT existing._deleted
      AND EXISTS (SELECT 1 FROM {{ batch }} AS any_row)
      AND NOT EXISTS (
          SELECT 1 FROM {{ batch }} AS present
          WHERE {% for column in keys %}present.{{ column }} = existing.{{ column }}{{ " AND " if not loop.last }}{% endfor %}
      )
    {%- endif -%}
{%- endmacro %}

{# Keep only incoming rows that are new or changed, so unchanged rows keep their audit columns. #}
{% macro changed_rows_only(incoming, keys, compared) -%}
    {%- if is_incremental() %}
WHERE NOT EXISTS (
    SELECT 1
    FROM {{ this }} AS existing
    WHERE {% for column in keys -%}
        existing.{{ column }} = {{ incoming }}.{{ column }}{{ " AND " if not loop.last }}
    {%- endfor %}
    {%- for column in compared %}
        AND existing.{{ column }} IS NOT DISTINCT FROM {{ incoming }}.{{ column }}
    {%- endfor %}
)
    {%- endif -%}
{%- endmacro %}
