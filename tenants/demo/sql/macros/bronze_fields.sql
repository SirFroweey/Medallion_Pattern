{# The Bronze contract shared by the local DuckDB and the Athena lakehouse targets. #}
{% macro bronze_fields() %}
    {{ return({
        'customer_id': 'BIGINT',
        'name': 'VARCHAR',
        'email': 'VARCHAR',
        'address': 'VARCHAR',
        'order_id': 'BIGINT',
        'amount': 'BIGINT'
    }) }}
{% endmacro %}

{# Apply the Bronze cleaning rules to a typed source expression, or NULL when the source lacks the column. #}
{% macro normalize_bronze_field(name, dtype, expression) -%}
    {%- if expression is none -%}
        CAST(NULL AS {{ dtype }})
    {%- elif name == 'email' -%}
        LOWER(TRIM({{ expression }}))
    {%- elif dtype == 'VARCHAR' -%}
        TRIM({{ expression }})
    {%- else -%}
        {{ expression }}
    {%- endif -%}
{%- endmacro %}
