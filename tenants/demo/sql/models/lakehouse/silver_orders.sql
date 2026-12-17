{#- Bronze -> Silver orders. New, changed or deleted orders get this run's audit columns. -#}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['object_id', 'customer_id', 'order_id'],
    tags=['silver'],
    partitioned_by=['object_id']
) }}

{% set batch = lakehouse_bronze_batch() %}

WITH incoming AS (
    SELECT
        '{{ var("object_id") }}' AS object_id,
        batch_orders.customer_id, batch_orders.order_id, batch_orders.amount, FALSE AS _deleted
    FROM ({{ bronze_orders(batch) }}) AS batch_orders
    {{ union_deleted_rows(batch, ['customer_id', 'order_id'], ['amount']) }}
)

SELECT incoming.*, {{ silver_audit_columns() }}
FROM incoming
{{ changed_rows_only('incoming', ['object_id', 'customer_id', 'order_id'], ['amount', '_deleted']) }}
