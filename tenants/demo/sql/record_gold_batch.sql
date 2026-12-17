INSERT INTO {gold_ledger} (tenant_id, batch_id, source_sequence, row_count)
VALUES (%s, %s, %s, %s)
ON CONFLICT (tenant_id, batch_id) DO NOTHING;
