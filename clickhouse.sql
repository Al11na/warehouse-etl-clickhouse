CREATE DATABASE IF NOT EXISTS warehouse_dwh;

CREATE OR REPLACE TABLE warehouse_dwh.stg_movement
(
    source_id Int64,
    movement_dt DateTime64(6, 'UTC'),
    movement_type LowCardinality(String),
    direction Int8,
    product_id Int32,
    warehouse_id Int32,
    quantity Decimal(14, 3),
    unit_price Nullable(Decimal(12, 2)),
    supplier_id Nullable(Int32),
    customer_id Nullable(Int32),
    receipt_item_id Nullable(Int64),
    shipment_item_id Nullable(Int64),
    source_modified_at DateTime64(6, 'UTC'),
    extracted_at DateTime64(6, 'UTC') DEFAULT now64(6, 'UTC'),
    batch_id UUID,
    reject_reason LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY source_id;

CREATE TABLE IF NOT EXISTS warehouse_dwh.quarantine_movement
AS warehouse_dwh.stg_movement
ENGINE = MergeTree
ORDER BY (source_id, source_modified_at);

CREATE OR REPLACE TABLE warehouse_dwh.fact_movement
ENGINE = MergeTree
PARTITION BY toYYYYMM(movement_date)
ORDER BY (warehouse_id, movement_date, product_id, movement_id)
AS
SELECT
    source_id AS movement_id,
    movement_dt,
    toDate(movement_dt) AS movement_date,
    movement_type,
    product_id,
    warehouse_id,
    supplier_id,
    customer_id,
    receipt_item_id,
    shipment_item_id,
    quantity,
    quantity * toDecimal64(direction, 0) AS signed_quantity,
    unit_price,
    toDecimal128(quantity, 3) * toDecimal128(unit_price, 2) AS amount,
    source_modified_at,
    batch_id
FROM warehouse_dwh.stg_movement
WHERE reject_reason = '';
