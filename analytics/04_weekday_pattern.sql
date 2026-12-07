WITH daily AS (
    SELECT day, sum(received_qty) AS units_received, sum(shipped_qty) AS units_shipped
    FROM warehouse_dwh.mart_daily_stock
    GROUP BY day
)
SELECT toDayOfWeek(day) AS weekday_mon1, count() AS days_observed,
       round(avg(toFloat64(units_received)), 2) AS avg_daily_receipts,
       round(avg(toFloat64(units_shipped)), 2) AS avg_daily_shipments
FROM daily
GROUP BY weekday_mon1
ORDER BY weekday_mon1;
