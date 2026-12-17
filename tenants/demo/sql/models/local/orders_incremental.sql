{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['customer_id', 'order_id']
) }}

SELECT incoming.customer_id, incoming.order_id, incoming.amount
FROM {{ ref('orders') }} AS incoming
{% if is_incremental() %}
WHERE NOT EXISTS (
    SELECT 1
    FROM {{ this }} AS existing
    WHERE existing.customer_id = incoming.customer_id
      AND existing.order_id = incoming.order_id
      AND existing.amount = incoming.amount
)
{% endif %}
