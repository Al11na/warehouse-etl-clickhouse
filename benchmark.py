"""Compare PostgreSQL OLTP and a ClickHouse fact on the same clean movements."""

import argparse
import csv
import io
import os
from decimal import Decimal
from statistics import median, quantiles
from time import perf_counter

import psycopg

from initial_load import clickhouse


DDL = """
CREATE OR REPLACE TABLE benchmark.fact_movement
(
    movement_id Int64,
    day Date,
    warehouse_id Int32,
    product_id Int32,
    movement_type_id Int16,
    quantity Decimal(14, 3),
    signed_quantity Decimal(18, 3),
    amount Decimal(38, 5),
    supplier_id Nullable(Int32)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(day)
ORDER BY (warehouse_id, day, product_id, movement_id)
"""
PG_FACT = """
SELECT m.movement_id, (m.movement_dt AT TIME ZONE 'UTC')::date AS day,
       m.warehouse_id, m.product_id, m.movement_type_id, m.quantity,
       m.quantity * t.direction AS signed_quantity,
       m.quantity * m.unit_price AS amount, m.supplier_id
FROM wh.movement m
JOIN wh.movement_type t USING (movement_type_id)
"""
TASKS = {
    "daily_warehouse_turnover": (
        """
        SELECT day, warehouse_id, count(*), sum(quantity), sum(signed_quantity), sum(amount)
        FROM {fact}
        GROUP BY day, warehouse_id ORDER BY day, warehouse_id
        """,
        None,
        None,
    ),
    "top_20_shipped_warehouse_1": (
        """
        SELECT product_id, sum(quantity) AS units, sum(amount)
        FROM {fact}
        WHERE warehouse_id = 1 AND movement_type_id = 2
          AND day BETWEEN '{first_day}' AND '{last_day}'
        GROUP BY product_id ORDER BY units DESC, product_id LIMIT 20
        """,
        None,
        None,
    ),
    "monthly_supplier_receipts": (
        """
        SELECT {month} AS period, supplier_id, count(*), sum(quantity), sum(amount)
        FROM {fact}
        WHERE movement_type_id = 1 AND supplier_id IS NOT NULL
        GROUP BY period, supplier_id ORDER BY period, supplier_id
        """,
        "date_trunc('month', day)::date",
        "toStartOfMonth(day)",
    ),
}


def prepare(source, min_rows):
    invalid, rows, last_day = source.execute("""
        SELECT count(*) FILTER (
                   WHERE quantity <= 0 OR unit_price IS NULL OR unit_price < 0
                      OR movement_dt < TIMESTAMPTZ '2000-01-01' OR movement_dt > now()
               ), count(*), max((movement_dt AT TIME ZONE 'UTC')::date)
        FROM wh.movement
    """).fetchone()
    if invalid or rows < min_rows:
        raise ValueError(f"Need clean benchmark data: rows={rows}, invalid={invalid}, min_rows={min_rows}")

    clickhouse("CREATE DATABASE IF NOT EXISTS benchmark")
    clickhouse(DDL)
    with source.cursor(name="benchmark_extract") as records:
        records.execute(PG_FACT)
        while batch := records.fetchmany(20_000):
            data = io.StringIO(newline="")
            writer = csv.writer(data, lineterminator="\n")
            writer.writerows(
                [r"\N" if value is None else value for value in row] for row in batch
            )
            clickhouse("INSERT INTO benchmark.fact_movement FORMAT CSV", data.getvalue().encode())
    ch_count, ch_unique = map(int, clickhouse("""
        SELECT count(), uniqExact(movement_id) FROM benchmark.fact_movement FORMAT TSV
    """).split())
    if (ch_count, ch_unique) != (rows, rows):
        raise RuntimeError(f"Snapshot differs: PostgreSQL={rows}, ClickHouse={ch_count}/{ch_unique}")
    return rows, last_day


def check_equal(pg_rows, ch_text, task):
    ch_rows = [line.split("\t") for line in ch_text.splitlines()]
    if len(pg_rows) != len(ch_rows):
        raise RuntimeError(f"{task}: result row counts differ")
    for index, (pg_row, ch_row) in enumerate(zip(pg_rows, ch_rows, strict=True), 1):
        converted = tuple(
            Decimal(value) if isinstance(reference, Decimal)
            else int(value) if isinstance(reference, int)
            else value
            for reference, value in zip(pg_row, ch_row, strict=True)
        )
        expected = tuple(value.isoformat() if hasattr(value, "isoformat") else value for value in pg_row)
        if converted != expected:
            raise RuntimeError(f"{task}: row {index} differs: {expected} != {converted}")


def measure(source, name, pg_sql, ch_sql, warmups, runs):
    def run_pg():
        return source.execute(pg_sql).fetchall()

    def run_ch():
        return clickhouse(ch_sql + " SETTINGS use_query_cache = 0 FORMAT TSV")

    pg_times, ch_times = [], []
    for attempt in range(warmups + runs):
        order = ("pg", "ch") if attempt % 2 == 0 else ("ch", "pg")
        results, times = {}, {}
        for engine in order:
            start = perf_counter()
            results[engine] = run_pg() if engine == "pg" else run_ch()
            times[engine] = (perf_counter() - start) * 1_000
        check_equal(results["pg"], results["ch"], name)
        if attempt >= warmups:
            pg_times.append(times["pg"])
            ch_times.append(times["ch"])

    pg_mid, ch_mid = median(pg_times), median(ch_times)
    pg_p90 = quantiles(pg_times, n=10, method="inclusive")[8]
    ch_p90 = quantiles(ch_times, n=10, method="inclusive")[8]
    print(f"{name},{pg_mid:.2f},{ch_mid:.2f},{pg_p90:.2f},{ch_p90:.2f},"
          f"{pg_mid / ch_mid:.2f},{len(results['pg'])},yes", flush=True)
    return pg_times, ch_times


def main():
    from datetime import timedelta

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warmup", type=int, default=2)
    parser.add_argument("--runs", type=int, default=10)
    parser.add_argument("--min-rows", type=int, default=500_000)
    args = parser.parse_args()
    if args.warmup < 1 or args.runs < 2 or args.min_rows < 1:
        parser.error("Use at least 1 warmup, 2 timed runs and 1 source row")

    with psycopg.connect(os.environ["WAREHOUSE_DSN"], prepare_threshold=None) as source:
        source.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        pg_version = source.execute("SHOW server_version").fetchone()[0]
        ch_version = clickhouse("SELECT version()").strip()
        rows, last_day = prepare(source, args.min_rows)
        first_day = last_day - timedelta(days=89)
        print(f"snapshot_rows={rows} PostgreSQL={pg_version} ClickHouse={ch_version} "
              f"warmup={args.warmup} runs={args.runs} filtered_period={first_day}..{last_day}")
        print("task,pg_median_ms,ch_median_ms,pg_p90_ms,ch_p90_ms,pg_over_ch,result_rows,match")
        raw = {}
        for name, (template, pg_month, ch_month) in TASKS.items():
            date_args = {"first_day": first_day, "last_day": last_day}
            pg_sql = template.format(fact=f"({PG_FACT}) AS fact", month=pg_month, **date_args)
            ch_sql = template.format(fact="benchmark.fact_movement", month=ch_month, **date_args)
            raw[name] = measure(source, name, pg_sql, ch_sql, args.warmup, args.runs)
        print("task,run,pg_ms,ch_ms")
        for name, (pg_times, ch_times) in raw.items():
            for run, (pg_ms, ch_ms) in enumerate(zip(pg_times, ch_times, strict=True), 1):
                print(f"{name},{run},{pg_ms:.2f},{ch_ms:.2f}")


if __name__ == "__main__":
    main()
