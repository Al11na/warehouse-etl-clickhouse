WITH RECURSIVE
requested AS MATERIALIZED (
    SELECT movement_id, warehouse_id, product_id
    FROM wh.movement
    {watermark_filter}
),
affected AS (
    SELECT DISTINCT warehouse_id, product_id FROM requested
),
checked AS MATERIALIZED (
    SELECT m.*, coalesce(t.code, 'UNKNOWN') AS code,
           coalesce(t.direction, 0) AS direction,
           CASE
               WHEN m.quantity <= 0 THEN 'NON_POSITIVE_QUANTITY'
               WHEN m.unit_price IS NULL THEN 'MISSING_PRICE'
               WHEN m.unit_price < 0 THEN 'NEGATIVE_PRICE'
               WHEN m.movement_dt < TIMESTAMPTZ '2000-01-01 00:00:00+00'
                 OR m.movement_dt > now() THEN 'INVALID_MOVEMENT_DATE'
               WHEN t.code IS NULL OR t.code NOT IN ('RECEIPT', 'SHIPMENT') THEN 'UNKNOWN_MOVEMENT_TYPE'
               WHEN t.code = 'RECEIPT' AND (r.receipt_id IS NULL OR r.status IS DISTINCT FROM 'POSTED'
                 OR m.customer_id IS NOT NULL OR m.shipment_item_id IS NOT NULL
                 OR m.supplier_id IS DISTINCT FROM r.supplier_id) THEN 'INVALID_RECEIPT_REFERENCE'
               WHEN t.code = 'SHIPMENT' AND (s.shipment_id IS NULL OR s.status IS DISTINCT FROM 'POSTED'
                 OR m.supplier_id IS NOT NULL OR m.receipt_item_id IS NOT NULL
                 OR m.customer_id IS DISTINCT FROM s.customer_id) THEN 'INVALID_SHIPMENT_REFERENCE'
               WHEN m.product_id IS DISTINCT FROM coalesce(ri.product_id, si.product_id)
                 OR m.warehouse_id IS DISTINCT FROM coalesce(r.warehouse_id, s.warehouse_id)
                 OR m.quantity IS DISTINCT FROM coalesce(ri.quantity, si.quantity)
                 OR m.unit_price IS DISTINCT FROM coalesce(ri.unit_price, si.unit_price)
                 OR m.movement_dt IS DISTINCT FROM coalesce(r.receipt_dt, s.shipment_dt)
                 THEN 'DOCUMENT_MISMATCH'
           END AS reason
    FROM affected a
    JOIN wh.movement m USING (warehouse_id, product_id)
    LEFT JOIN wh.movement_type t USING (movement_type_id)
    LEFT JOIN wh.receipt_item ri ON ri.receipt_item_id = m.receipt_item_id
    LEFT JOIN wh.receipt r ON r.receipt_id = ri.receipt_id
    LEFT JOIN wh.shipment_item si ON si.shipment_item_id = m.shipment_item_id
    LEFT JOIN wh.shipment s ON s.shipment_id = si.shipment_id
),
fingerprinted AS (
    SELECT *, row_number() OVER (
        PARTITION BY movement_type_id, movement_dt, warehouse_id, product_id,
                     supplier_id, customer_id, quantity, unit_price
        ORDER BY movement_id
    ) AS copy_number
    FROM checked
    WHERE reason IS NULL
),
ordered AS MATERIALIZED (
    SELECT *, row_number() OVER (
        PARTITION BY warehouse_id, product_id ORDER BY movement_dt, movement_id
    ) AS position
    FROM fingerprinted
    WHERE copy_number = 1
),
balances AS (
    SELECT movement_id, warehouse_id, product_id, position,
           greatest(quantity * direction, 0) AS balance,
           direction < 0 AS oversell
    FROM ordered
    WHERE position = 1
    UNION ALL
    SELECT n.movement_id, n.warehouse_id, n.product_id, n.position,
           CASE WHEN b.balance + n.quantity * n.direction < 0 THEN b.balance
                ELSE b.balance + n.quantity * n.direction END,
           b.balance + n.quantity * n.direction < 0
    FROM balances b
    JOIN ordered n ON n.warehouse_id = b.warehouse_id AND n.product_id = b.product_id
                  AND n.position = b.position + 1
)
SELECT c.movement_id, c.movement_dt, c.code, c.direction, c.product_id, c.warehouse_id,
       c.quantity, c.unit_price, c.supplier_id, c.customer_id, c.receipt_item_id,
       c.shipment_item_id, c.modified_at,
       coalesce(c.reason,
                CASE WHEN f.copy_number > 1 THEN 'SUSPECTED_DUPLICATE'
                     WHEN b.oversell THEN 'INSUFFICIENT_STOCK' END, '') AS reject_reason
FROM requested q
JOIN checked c USING (movement_id)
LEFT JOIN fingerprinted f USING (movement_id)
LEFT JOIN balances b USING (movement_id)
