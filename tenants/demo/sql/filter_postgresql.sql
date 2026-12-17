SELECT *
FROM (
    {source_query}
) AS source_rows
WHERE (CAST(%(customer_id)s AS bigint) IS NULL OR CAST({customer_column} AS bigint) = %(customer_id)s)
  AND (CAST(%(order_id)s AS bigint) IS NULL OR CAST({order_column} AS bigint) = %(order_id)s)
ORDER BY {customer_column}, {order_column};
