{# Data-quality queries shared by both targets. A test fails when its query returns rows. #}

{% macro invalid_bronze_rows(rows) %}
SELECT customer_id
FROM {{ rows }}
WHERE customer_id IS NULL OR name IS NULL OR email IS NULL OR address IS NULL
   OR (order_id IS NULL AND amount IS NOT NULL)
   OR (order_id IS NOT NULL AND amount IS NULL)
   OR amount < 0
{% endmacro %}

{% macro conflicting_bronze_parents(rows) %}
SELECT customer_id
FROM {{ rows }}
GROUP BY customer_id
HAVING COUNT(DISTINCT name) > 1
    OR COUNT(DISTINCT email) > 1
    OR COUNT(DISTINCT address) > 1
{% endmacro %}

{% macro duplicate_customer_orders(orders) %}
SELECT customer_id, order_id
FROM {{ orders }}
GROUP BY customer_id, order_id
HAVING COUNT(*) > 1
{% endmacro %}

{% macro unreconciled_customer_totals(customers, orders) %}
SELECT customers.customer_id
FROM {{ customers }} AS customers
LEFT JOIN {{ orders }} AS orders ON customers.customer_id = orders.customer_id
GROUP BY customers.customer_id, customers.order_count, customers.total_spent
HAVING customers.order_count <> COUNT(orders.order_id)
    OR customers.total_spent <> COALESCE(SUM(orders.amount), 0)
{% endmacro %}
