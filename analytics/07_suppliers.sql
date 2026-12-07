SELECT supplier_id, count() AS receipt_lines, uniqExact(product_id) AS distinct_products,
       countDistinct(movement_date) AS active_days,
       sum(quantity) AS units_received, sum(amount) AS received_amount
FROM warehouse_dwh.fact_movement
WHERE movement_type = 'RECEIPT' AND isNotNull(supplier_id)
GROUP BY supplier_id
ORDER BY received_amount DESC, supplier_id
LIMIT 10;
