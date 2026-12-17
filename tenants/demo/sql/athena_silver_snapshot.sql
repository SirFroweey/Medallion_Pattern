SELECT
    snapshots.snapshot_id,
    to_iso8601(snapshots.committed_at) AS committed_at
FROM {silver_snapshots} AS snapshots
ORDER BY snapshots.committed_at DESC
LIMIT 1
