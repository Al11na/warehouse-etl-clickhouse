CREATE OR REPLACE VIEW warehouse_dwh.mart_daily_turnover AS
SELECT
    movement_date AS day,
    warehouse_id,
    product_id,
    sumIf(quantity, movement_type = 'RECEIPT') AS received_qty,
    sumIf(quantity, movement_type = 'SHIPMENT') AS shipped_qty,
    sum(signed_quantity) AS net_qty,
    sumIf(amount, movement_type = 'RECEIPT') AS received_amount,
    sumIf(amount, movement_type = 'SHIPMENT') AS shipped_amount,
    sum(amount) AS total_amount,
    count() AS movement_count,
    round(toFloat64(total_amount) / nullIf(toFloat64(received_qty + shipped_qty), 0), 2)
        AS weighted_avg_unit_price
FROM warehouse_dwh.fact_movement
GROUP BY day, warehouse_id, product_id;

CREATE OR REPLACE VIEW warehouse_dwh.mart_daily_stock AS
WITH
    pair_starts AS (
        SELECT warehouse_id, product_id, min(day) AS first_day
        FROM warehouse_dwh.mart_daily_turnover
        GROUP BY warehouse_id, product_id
    ),
    calendar AS (
        SELECT
            warehouse_id,
            product_id,
            addDays(first_day, arrayJoin(range(toUInt32(
                dateDiff('day', first_day, (
                    SELECT max(day) FROM warehouse_dwh.mart_daily_turnover
                )) + 1
            )))) AS day
        FROM pair_starts
    ),
    daily AS (
        SELECT
            c.day AS day,
            c.warehouse_id AS warehouse_id,
            c.product_id AS product_id,
            coalesce(t.received_qty, toDecimal128(0, 3)) AS received_qty,
            coalesce(t.shipped_qty, toDecimal128(0, 3)) AS shipped_qty,
            coalesce(t.net_qty, toDecimal128(0, 3)) AS net_qty
        FROM calendar AS c
        LEFT JOIN warehouse_dwh.mart_daily_turnover AS t
            ON c.day = t.day AND c.warehouse_id = t.warehouse_id AND c.product_id = t.product_id
    ),
    balances AS (
        SELECT *,
               sum(net_qty) OVER (
                   PARTITION BY warehouse_id, product_id ORDER BY day
                   ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
               ) AS closing_qty
        FROM daily
    )
SELECT day, warehouse_id, product_id, closing_qty - net_qty AS opening_qty,
       received_qty, shipped_qty, net_qty, closing_qty,
       closing_qty <= 0 AS out_of_stock
FROM balances;
