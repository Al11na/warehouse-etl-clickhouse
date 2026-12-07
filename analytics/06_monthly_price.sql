WITH featured AS (
    SELECT product_id
    FROM warehouse_dwh.fact_movement
    WHERE movement_type = 'SHIPMENT'
    GROUP BY product_id
    HAVING uniqExact(toStartOfMonth(movement_date)) >= 2
    ORDER BY sum(quantity) DESC, product_id
    LIMIT 5
),
monthly AS (
    SELECT product_id, toStartOfMonth(movement_date) AS month,
           sum(quantity) AS units_shipped,
           toFloat64(sum(amount)) / nullIf(toFloat64(sum(quantity)), 0) AS avg_unit_price
    FROM warehouse_dwh.fact_movement
    WHERE movement_type = 'SHIPMENT' AND product_id IN (SELECT product_id FROM featured)
    GROUP BY product_id, month
),
compared AS (
    SELECT *,
           lagInFrame(toNullable(avg_unit_price), 1, NULL) OVER (
               PARTITION BY product_id ORDER BY month
               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
           ) AS previous_observed_price
    FROM monthly
)
SELECT product_id, month, units_shipped, round(avg_unit_price, 2) AS weighted_price,
       round(previous_observed_price, 2) AS previous_weighted_price,
       round(avg_unit_price - previous_observed_price, 2) AS price_change
FROM compared
ORDER BY product_id, month;
