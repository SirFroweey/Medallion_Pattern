UNLOAD (
    SELECT customer_id, name, email, address, total_spent, order_count, _deleted AS deleted
    FROM {silver_table} FOR VERSION AS OF {snapshot_id}
    WHERE object_id = {object_id}
      AND _silver_run_id IN ({silver_run_ids})
)
TO {destination}
WITH (format = 'JSON', compression = 'GZIP')
