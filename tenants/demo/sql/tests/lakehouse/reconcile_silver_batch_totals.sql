{#- The batch's customers in Silver must match the batch's orders. Customers absent from the batch are not checked. -#}
{{ config(tags=['silver']) }}

{% set batch = lakehouse_bronze_batch() %}

{{ unreconciled_customer_totals(
    "(SELECT silver.customer_id, silver.order_count, silver.total_spent FROM " ~ ref('silver_customers') ~ " AS silver"
    ~ " WHERE silver.object_id = '" ~ var('object_id') ~ "'"
    ~ " AND silver.customer_id IN (SELECT customer_id FROM " ~ batch ~ "))",
    "(" ~ bronze_orders(batch) ~ ")"
) }}
