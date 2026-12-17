{{ config(materialized='view') }}

{% if var('input_kind', 'entities') == 'bronze' %}
{{ bronze_customers(ref('staged_bronze_rows')) }}
{% else %}
SELECT *
FROM read_json(
    '{{ var("input_path") | replace("'", "''") }}',
    format = 'array',
    columns = {
        'customer_id': 'BIGINT',
        'name': 'VARCHAR',
        'email': 'VARCHAR',
        'address': 'VARCHAR',
        'total_spent': 'BIGINT',
        'order_count': 'BIGINT',
        'orders': 'STRUCT(order_id BIGINT, amount BIGINT)[]'
    }
)
{% endif %}
