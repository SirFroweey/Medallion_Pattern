{{ config(enabled=target.type == 'duckdb' and var('input_kind', 'entities') == 'bronze') }}

{{ invalid_bronze_rows(ref('staged_bronze_rows')) }}
