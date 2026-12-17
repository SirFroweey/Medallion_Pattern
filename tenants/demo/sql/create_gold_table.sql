CREATE TABLE IF NOT EXISTS {gold_table} (
    tenant_id text NOT NULL,
    customer_id bigint NOT NULL,
    name text NOT NULL,
    email text NOT NULL,
    address text NOT NULL,
    total_spent bigint NOT NULL CHECK (total_spent >= 0),
    order_count bigint NOT NULL CHECK (order_count >= 0),
    PRIMARY KEY (tenant_id, customer_id)
);
