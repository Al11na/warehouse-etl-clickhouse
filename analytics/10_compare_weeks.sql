WITH (SELECT max(day) FROM warehouse_dwh.mart_daily_stock) AS last_day
SELECT warehouse_id,
       sumIf(shipped_qty, day >= subtractDays(last_day, 6)) AS shipped_last_7d,
       sumIf(shipped_qty, day < subtractDays(last_day, 6)) AS shipped_previous_7d,
       shipped_last_7d - shipped_previous_7d AS change_units,
       round(100.0 * toFloat64(change_units) / nullIf(toFloat64(shipped_previous_7d), 0), 1)
           AS change_pct
FROM warehouse_dwh.mart_daily_stock
WHERE day BETWEEN subtractDays(last_day, 13) AND last_day
GROUP BY warehouse_id
ORDER BY warehouse_id;
