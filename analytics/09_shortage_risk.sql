WITH daily AS (
    SELECT day, warehouse_id, product_id, closing_qty,
           avg(toFloat64(shipped_qty)) OVER (
               PARTITION BY warehouse_id, product_id ORDER BY day
               ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
           ) AS avg_daily_shipped,
           count() OVER (
               PARTITION BY warehouse_id, product_id ORDER BY day
               ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
           ) AS observed_days
    FROM warehouse_dwh.mart_daily_stock
),
latest AS (
    SELECT *,
           toFloat64(closing_qty) / nullIf(avg_daily_shipped, 0) AS days_of_cover
    FROM daily
    WHERE day = (SELECT max(day) FROM warehouse_dwh.mart_daily_stock)
      AND observed_days = 7 AND avg_daily_shipped > 0
)
SELECT day, warehouse_id, product_id, closing_qty,
       round(avg_daily_shipped, 2) AS avg_shipped_7d,
       round(days_of_cover, 2) AS estimated_days_of_cover
FROM latest
WHERE days_of_cover <= 3
ORDER BY days_of_cover, warehouse_id, product_id
LIMIT 20;
