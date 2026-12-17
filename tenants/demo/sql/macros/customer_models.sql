{# Silver logic shared by both targets. Each macro takes a relation or a parenthesized subquery. #}

{% macro bronze_orders(rows) %}
SELECT DISTINCT customer_id, order_id, amount
FROM {{ rows }}
WHERE order_id IS NOT NULL AND amount IS NOT NULL
{% endmacro %}

{% macro bronze_customers(rows) %}
SELECT customer_id, MIN(name) AS name, MIN(email) AS email, MIN(address) AS address
FROM {{ rows }}
GROUP BY customer_id
{% endmacro %}

{% macro customer_totals(customers, orders) %}
WITH totals AS (
    SELECT customer_id, CAST(SUM(amount) AS BIGINT) AS total_spent, COUNT(*) AS order_count
    FROM {{ orders }}
    GROUP BY customer_id
)
SELECT
    customer.customer_id,
    customer.name,
    customer.email,
    customer.address,
    COALESCE(totals.total_spent, 0) AS total_spent,
    COALESCE(totals.order_count, 0) AS order_count
FROM {{ customers }} AS customer
LEFT JOIN totals ON customer.customer_id = totals.customer_id
{% endmacro %}
