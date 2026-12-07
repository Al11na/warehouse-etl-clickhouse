WITH featured AS (
    SELECT warehouse_id, product_id
    FROM warehouse_dwh.mart_daily_turnover
    GROUP BY warehouse_id, product_id
    ORDER BY sum(shipped_qty) DESC, warehouse_id, product_id
    LIMIT 1
)
SELECT day, warehouse_id, product_id, opening_qty, received_qty, shipped_qty, closing_qty
FROM warehouse_dwh.mart_daily_stock
WHERE (warehouse_id, product_id) IN (SELECT warehouse_id, product_id FROM featured)
ORDER BY day DESC
LIMIT 14;
