SELECT DISTINCT customer_id, name, email, address, order_id, amount
FROM read_parquet(?)
ORDER BY customer_id, order_id, amount, name, email, address;
