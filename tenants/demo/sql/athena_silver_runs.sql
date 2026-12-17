SELECT
    _silver_run_id AS silver_run_id,
    COUNT(*) AS row_count
FROM {silver_table} FOR VERSION AS OF {snapshot_id}
WHERE object_id = {object_id}
GROUP BY _silver_run_id
ORDER BY MAX(_ingested_at), _silver_run_id
