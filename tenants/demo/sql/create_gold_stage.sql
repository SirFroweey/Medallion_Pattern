CREATE TEMP TABLE gold_customer_stage
    (LIKE {gold_table} INCLUDING ALL)
    ON COMMIT DROP;
