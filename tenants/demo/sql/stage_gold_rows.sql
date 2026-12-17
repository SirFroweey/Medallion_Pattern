INSERT INTO gold_customer_stage
    (tenant_id, customer_id, name, email, address, total_spent, order_count)
VALUES
    (%(tenant_id)s, %(customer_id)s, %(name)s, %(email)s, %(address)s,
     %(total_spent)s, %(order_count)s);
