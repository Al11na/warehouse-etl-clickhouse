SELECT movement_type, count() AS operations,
       round(avg(toFloat64(quantity)), 2) AS avg_units_per_operation,
       round(avg(toFloat64(amount)), 2) AS avg_amount_per_operation
FROM warehouse_dwh.fact_movement
GROUP BY movement_type
ORDER BY movement_type;
