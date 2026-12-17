-- Serialize publication, including first-run schema and table creation.
SELECT pg_advisory_xact_lock(hashtext('gold.customer_summary'));
