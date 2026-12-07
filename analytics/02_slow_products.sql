WITH totals AS (
    SELECT product_id, sum(shipped_qty) AS units_shipped, sum(received_qty) AS units_received
    FROM warehouse_dwh.mart_daily_turnover
    GROUP BY product_id
)
SELECT product_id, units_received, units_shipped,
       round(100.0 * toFloat64(units_shipped) / nullIf(toFloat64(units_received), 0), 1)
           AS shipped_pct_of_received
FROM totals
WHERE units_received > 0
ORDER BY units_shipped, product_id
LIMIT 10;
