{{ config(tags=['bronze']) }}

{{ conflicting_bronze_parents(lakehouse_bronze_batch()) }}
