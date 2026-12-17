SELECT customer_id, name, email, address, total_spent, order_count
FROM read_parquet(?)
ORDER BY total_spent DESC, customer_id;
