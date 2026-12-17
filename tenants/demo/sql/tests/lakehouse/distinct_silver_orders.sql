{{ config(tags=['silver']) }}

{{ duplicate_customer_orders(
    "(SELECT customer_id, order_id FROM " ~ ref('silver_orders') ~ " WHERE object_id = '" ~ var('object_id') ~ "')"
) }}
