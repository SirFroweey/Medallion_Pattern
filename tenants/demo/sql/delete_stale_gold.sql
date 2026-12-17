DELETE FROM {gold_table} AS existing
WHERE existing.tenant_id = %s
  AND NOT EXISTS (
      SELECT 1 FROM gold_customer_stage AS staged
      WHERE staged.tenant_id = existing.tenant_id AND staged.customer_id = existing.customer_id
  );
