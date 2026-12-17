SELECT MAX(source_sequence COLLATE "C")
FROM {gold_ledger}
WHERE tenant_id = %s;
