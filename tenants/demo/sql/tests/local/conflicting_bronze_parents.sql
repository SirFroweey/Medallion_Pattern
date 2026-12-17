{{ config(enabled=target.type == 'duckdb' and var('input_kind', 'entities') == 'bronze') }}

{{ conflicting_bronze_parents(ref('staged_bronze_rows')) }}
