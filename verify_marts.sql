-- Turnover compared with all accepted movement facts.
WITH
    fact AS (
        SELECT count() AS operations, sumIf(quantity, movement_type = 'RECEIPT') AS received,
               sumIf(quantity, movement_type = 'SHIPMENT') AS shipped,
               sum(signed_quantity) AS net, sum(amount) AS gross_amount
        FROM warehouse_dwh.fact_movement
    ),
    mart AS (
        SELECT sum(movement_count) AS operations, sum(received_qty) AS received,
               sum(shipped_qty) AS shipped, sum(net_qty) AS net, sum(total_amount) AS gross_amount
        FROM warehouse_dwh.mart_daily_turnover
    )
SELECT f.operations AS fact_operations, m.operations AS mart_operations,
       m.received AS received, m.shipped AS shipped, m.net AS net, m.gross_amount AS gross_amount,
       (f.operations, f.received, f.shipped, f.net, f.gross_amount)
           = (m.operations, m.received, m.shipped, m.net, m.gross_amount) AS turnover_matches
FROM fact AS f CROSS JOIN mart AS m;

-- Compare the latest closing balance for every pair, including missing pairs.
WITH
    fact AS (
        SELECT warehouse_id, product_id, sum(signed_quantity) AS balance
        FROM warehouse_dwh.fact_movement
        GROUP BY warehouse_id, product_id
    ),
    mart AS (
        SELECT warehouse_id, product_id, argMax(closing_qty, day) AS balance
        FROM warehouse_dwh.mart_daily_stock
        GROUP BY warehouse_id, product_id
    )
SELECT countIf(isNull(f.warehouse_id) OR isNull(m.warehouse_id)
               OR f.balance != m.balance) AS stock_pairs_with_mismatch,
       sum(m.balance) AS closing_qty_total
FROM fact AS f FULL OUTER JOIN mart AS m
    ON f.warehouse_id = m.warehouse_id AND f.product_id = m.product_id
SETTINGS join_use_nulls = 1;

-- Verify grain, day continuity and carry-forward on days with no movement.
SELECT count() AS stock_pairs,
       countIf(days != unique_days OR days != span_days) AS pairs_with_calendar_errors,
       sum(carry_errors) AS carry_errors,
       sum(idle_days) AS idle_days
FROM (
    SELECT warehouse_id, product_id, count() AS days, uniqExact(day) AS unique_days,
           dateDiff('day', min(day), max(day)) + 1 AS span_days,
           countIf(received_qty = 0 AND shipped_qty = 0 AND opening_qty != closing_qty) AS carry_errors,
           countIf(received_qty = 0 AND shipped_qty = 0) AS idle_days
    FROM warehouse_dwh.mart_daily_stock
    GROUP BY warehouse_id, product_id
);
