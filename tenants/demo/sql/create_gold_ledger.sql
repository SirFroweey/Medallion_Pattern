CREATE TABLE IF NOT EXISTS {gold_ledger} (
    tenant_id text NOT NULL,
    batch_id text NOT NULL,
    source_sequence text NOT NULL,
    row_count bigint NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, batch_id)
);
