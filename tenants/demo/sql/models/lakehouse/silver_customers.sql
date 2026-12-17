{#- Bronze -> Silver customer summaries, the rows the consumer loads into Gold. Deleted customers stay, marked _deleted. -#}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['object_id', 'customer_id'],
    tags=['silver'],
    partitioned_by=['object_id']
) }}

{% set batch = lakehouse_bronze_batch() %}
{% set values = ['name', 'email', 'address', 'total_spent', 'order_count'] %}

WITH incoming AS (
    SELECT
        '{{ var("object_id") }}' AS object_id,
        summary.customer_id, summary.name, summary.email, summary.address,
        summary.total_spent, summary.order_count, FALSE AS _deleted
    FROM (
        {{ customer_totals('(' ~ bronze_customers(batch) ~ ')', '(' ~ bronze_orders(batch) ~ ')') }}
    ) AS summary
    {{ union_deleted_rows(batch, ['customer_id'], values) }}
)

SELECT incoming.*, {{ silver_audit_columns() }}
FROM incoming
{{ changed_rows_only('incoming', ['object_id', 'customer_id'], values + ['_deleted']) }}
