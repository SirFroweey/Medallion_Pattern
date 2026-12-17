{% macro export_parquet(relation, path) %}
    COPY {{ relation }} TO '{{ path | replace("'", "''") }}' (FORMAT PARQUET)
{% endmacro %}
