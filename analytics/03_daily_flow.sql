WITH daily AS (
    SELECT day, sum(received_qty) AS units_received, sum(shipped_qty) AS units_shipped
    FROM warehouse_dwh.mart_daily_stock
    GROUP BY day
),
compared AS (
    SELECT *,
           lagInFrame(toNullable(units_shipped), 1, NULL) OVER (
               ORDER BY day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
           ) AS previous_day_shipped
    FROM daily
)
SELECT day, units_received, units_shipped, previous_day_shipped,
       units_shipped - previous_day_shipped AS shipment_change
FROM compared
ORDER BY day DESC
LIMIT 14;
