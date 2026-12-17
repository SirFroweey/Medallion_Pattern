{{ config(materialized='table', enabled=target.type == 'duckdb' and var('input_kind', 'entities') == 'bronze') }}

SELECT customer_id, name, email, address, order_id, amount
FROM read_parquet('{{ var("input_path") | replace("'", "''") }}')
