CREATE TABLE IF NOT EXISTS warehouse_dwh.etl_run_log
(
    batch_id UUID,
    mode LowCardinality(String),
    started_at DateTime64(6, 'UTC'),
    finished_at Nullable(DateTime64(6, 'UTC')),
    status LowCardinality(String),
    rows_read UInt64,
    rows_loaded UInt64,
    rows_rejected UInt64,
    error_message Nullable(String),
    stage_version UInt8
)
ENGINE = ReplacingMergeTree(stage_version)
ORDER BY batch_id
