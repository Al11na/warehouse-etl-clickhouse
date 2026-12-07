SELECT product_id, sum(shipped_qty) AS units_shipped,
       sum(received_qty) AS units_received, sum(movement_count) AS operations
FROM warehouse_dwh.mart_daily_turnover
GROUP BY product_id
HAVING units_shipped > 0
ORDER BY units_shipped DESC, product_id
LIMIT 10;
