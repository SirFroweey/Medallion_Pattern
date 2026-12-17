INSERT INTO {gold_table}
    (tenant_id, customer_id, name, email, address, total_spent, order_count)
SELECT tenant_id, customer_id, name, email, address, total_spent, order_count
FROM gold_customer_stage
ON CONFLICT (tenant_id, customer_id) DO UPDATE SET
    name = EXCLUDED.name,
    email = EXCLUDED.email,
    address = EXCLUDED.address,
    total_spent = EXCLUDED.total_spent,
    order_count = EXCLUDED.order_count;
