SELECT c.customer_id, c.name, c.email, o.order_id, o.amount, c.address
FROM source.customers AS c
LEFT JOIN source.orders AS o USING (customer_id)
LEFT JOIN source.order_items AS i USING (order_id)
ORDER BY c.customer_id, o.order_id, i.item_id;
