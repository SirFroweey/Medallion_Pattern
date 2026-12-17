SELECT *
FROM (
    {source_query}
) AS source_rows
WHERE (:customer_id IS NULL OR {customer_column} = :customer_id)
  AND (:order_id IS NULL OR {order_column} = :order_id)
ORDER BY {customer_column}, {order_column};
