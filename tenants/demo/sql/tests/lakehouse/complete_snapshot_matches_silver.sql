{#- After a complete source snapshot, Silver must not show a customer the snapshot does not contain. -#}
{{ config(tags=['silver']) }}

{% set batch = lakehouse_bronze_batch() %}

SELECT silver.customer_id
FROM {{ ref('silver_customers') }} AS silver
WHERE silver.object_id = '{{ var("object_id") }}'
  AND NOT silver._deleted
  AND {{ 'TRUE' if var('complete_snapshot', false) else 'FALSE' }}
  AND EXISTS (SELECT 1 FROM {{ batch }} AS any_row)
  AND NOT EXISTS (SELECT 1 FROM {{ batch }} AS present WHERE present.customer_id = silver.customer_id)
