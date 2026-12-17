{{ config(materialized='table', post_hook=export_parquet(this, var('output_path') ~ '/' ~ var('silver_files')['customers'])) }}

{% if var('input_kind', 'entities') == 'bronze' %}
{{ customer_totals(ref('staged_customers'), ref('orders')) }}
{% else %}
SELECT customer_id, name, email, address, total_spent, order_count
FROM {{ ref('staged_customers') }}
{% endif %}
