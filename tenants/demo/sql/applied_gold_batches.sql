SELECT batch_id
FROM {gold_ledger}
WHERE tenant_id = %s AND batch_id = ANY(%s);
