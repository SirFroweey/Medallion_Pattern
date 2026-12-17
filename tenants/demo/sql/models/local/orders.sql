{{ config(materialized='table', post_hook=export_parquet(this, var('output_path') ~ '/' ~ var('silver_files')['orders'])) }}

{% if var('input_kind', 'entities') == 'bronze' %}
{{ bronze_orders(ref('staged_bronze_rows')) }}
{% else %}
SELECT customers.customer_id, items.order_row.order_id, items.order_row.amount
FROM {{ ref('staged_customers') }} AS customers
CROSS JOIN UNNEST(customers.orders) AS items(order_row)
{% endif %}
