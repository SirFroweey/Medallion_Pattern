DELETE FROM {gold_table}
WHERE tenant_id = %s AND customer_id = ANY(%s);
