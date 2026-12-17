{{ config(tags=['bronze']) }}

{{ invalid_bronze_rows(lakehouse_bronze_batch()) }}
