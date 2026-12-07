"""Initial and incremental refresh of the movement fact."""

import argparse
import csv
import io
import json
import os
import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import uuid4

import psycopg


QUALITY = Path(__file__).with_name("movement_quality.sql").read_text(encoding="utf-8-sig")
QUARANTINE = "warehouse_dwh.quarantine_movement"
FACT = "warehouse_dwh.fact_movement"
NEXT_FACT = "warehouse_dwh.fact_movement_next"
CHANGED = """
    SELECT s.source_id
    FROM warehouse_dwh.stg_movement AS s
    LEFT ANTI JOIN warehouse_dwh.fact_movement AS f
        ON s.source_id = f.movement_id
       AND s.source_modified_at = f.source_modified_at
    WHERE s.reject_reason = ''
"""
REJECTED_IDS = "SELECT source_id FROM warehouse_dwh.stg_movement WHERE reject_reason != ''"
PG_TOTALS = """
    SELECT code, count(*), sum(quantity), sum(quantity * direction),
           coalesce(sum(quantity * unit_price), 0)
    FROM ({quality}) AS checked
    WHERE reject_reason = ''
    GROUP BY code
"""
CH_TOTALS = """
    SELECT movement_type, count(), sum(quantity), sum(signed_quantity),
           coalesce(sum(amount), 0)
    FROM {table}
    GROUP BY movement_type
    FORMAT TSV
"""


def clickhouse(query, data=b""):
    # ClickHouse joins the URL query and the HTTP body with a newline.
    # End at FORMAT CSV so the next line starts with the first CSV record.
    url = os.environ["CLICKHOUSE_URL"] + "?" + urlencode({"query": query.strip()})
    request = Request(url, data=data, headers={
        "X-ClickHouse-User": os.environ["CLICKHOUSE_USER"],
        "X-ClickHouse-Key": os.environ["CLICKHOUSE_PASSWORD"],
    })
    try:
        with urlopen(request, timeout=90) as response:
            return response.read().decode()
    except HTTPError as error:
        raise RuntimeError(error.read().decode(errors="replace")) from error


def utc_timestamp(value):
    return value.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")


def extract(source, batch_id, watermark, verify):
    csv_data = io.StringIO(newline="")
    writer = csv.writer(csv_data, lineterminator="\n")
    filter_sql = "WHERE modified_at >= %s" if watermark is not None else ""
    query = QUALITY.format(watermark_filter=filter_sql)
    params = (watermark,) if watermark is not None else ()
    with source.transaction():
        source.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        expected = None
        if verify:
            totals = PG_TOTALS.format(quality=QUALITY.format(watermark_filter=""))
            expected = {code: (count, qty, signed, amount)
                        for code, count, qty, signed, amount in source.execute(totals)}
        records = source.execute(query + " ORDER BY c.movement_id", params)
        for row in records:
            values = list(row)
            values[1] = utc_timestamp(row[1])
            values[12] = utc_timestamp(row[12])
            writer.writerow([r"\N" if value is None else value for value in values]
                            + [batch_id])
    return records.rowcount, csv_data.getvalue().encode(), expected


def stage(staging, data, rows_read):
    clickhouse(staging)
    if not rows_read:
        return
    clickhouse("""
        INSERT INTO warehouse_dwh.stg_movement
        (source_id, movement_dt, movement_type, direction, product_id, warehouse_id,
         quantity, unit_price, supplier_id, customer_id, receipt_item_id,
         shipment_item_id, source_modified_at, reject_reason, batch_id)
        FORMAT CSV
    """, data)
    count = int(clickhouse("SELECT count() FROM warehouse_dwh.stg_movement"))
    if count != rows_read:
        raise RuntimeError(f"Staging count differs from extraction: {count} != {rows_read}")


def quarantine():
    # Re-reading the watermark boundary can bring back the same rejected version.
    clickhouse(f"""
        INSERT INTO {QUARANTINE}
        SELECT s.*
        FROM warehouse_dwh.stg_movement AS s
        LEFT ANTI JOIN {QUARANTINE} AS q
            ON s.source_id = q.source_id
           AND s.source_modified_at = q.source_modified_at
        WHERE s.reject_reason != ''
    """)
    return int(clickhouse(f"SELECT count() FROM ({REJECTED_IDS})"))


def reconcile(table, expected):
    actual = {}
    for line in clickhouse(CH_TOTALS.format(table=table)).splitlines():
        code, count, qty, signed, amount = line.split("\t")
        actual[code] = (int(count), Decimal(qty), Decimal(signed), Decimal(amount))
    if actual != expected:
        raise RuntimeError(f"Reconciliation failed: PostgreSQL={expected}, ClickHouse={actual}")

    for code, (count, qty, signed, amount) in sorted(actual.items()):
        print(f"{code}: rows={count} quantity={qty} signed_quantity={signed} amount={amount}")
    print("Accepted PostgreSQL and ClickHouse totals match.")


@dataclass
class LoadRun:
    batch_id: str
    mode: str
    started_at: str
    rows_read: int = 0
    rows_loaded: int = 0
    rows_rejected: int = 0

    def write_log(self, status, error_message=None):
        finished = status != "RUNNING"
        record = {
            **vars(self),
            "status": status,
            "finished_at": utc_timestamp(datetime.now(UTC)) if finished else None,
            "error_message": error_message,
            "stage_version": 2 if finished else 1,
        }
        clickhouse(
            "INSERT INTO warehouse_dwh.etl_run_log FORMAT JSONEachRow",
            (json.dumps(record) + "\n").encode("utf-8"),
        )


def load(source, run, incremental, verify, fail_before_publish=False):
    database, staging, quarantine_ddl, fact = Path(__file__).with_name("clickhouse.sql").read_text(
        encoding="utf-8"
    ).strip().rstrip(";").split(";")
    watermark = None
    before = 0
    if incremental:
        before_text, timestamp = clickhouse(f"""
            SELECT count(), max(source_modified_at) FROM {FACT} FORMAT TSV
        """).strip().split("\t")
        before = int(before_text)
        if not before:
            raise RuntimeError("Run the initial load before incremental loading")
        watermark = datetime.fromisoformat(timestamp).replace(tzinfo=UTC)

    batch_id = run.batch_id
    rows_read, data, expected = extract(source, batch_id, watermark, verify)
    run.rows_read = rows_read
    if not incremental and not rows_read:
        raise RuntimeError("Source is empty")
    clickhouse(database)
    stage(staging, data, rows_read)
    clickhouse(quarantine_ddl)
    rows_rejected = quarantine() if rows_read else 0
    run.rows_rejected = rows_rejected
    rows_loaded = rows_read - rows_rejected
    removed = 0
    if incremental and rows_read:
        rows_loaded = int(clickhouse(f"SELECT count() FROM ({CHANGED})"))
        if rows_rejected:
            removed = int(clickhouse(f"""
                SELECT count() FROM {FACT} WHERE movement_id IN ({REJECTED_IDS})
            """))

    if rows_loaded or removed or not incremental:
        candidate = fact.replace(FACT, NEXT_FACT, 1)
        if incremental:
            candidate += f"""
                AND source_id IN ({CHANGED})
                UNION ALL
                SELECT * FROM {FACT}
                WHERE movement_id NOT IN ({CHANGED}) AND movement_id NOT IN ({REJECTED_IDS})
            """
        clickhouse(candidate)
        count, unique_ids = map(int, clickhouse(f"""
            SELECT count(), uniqExact(movement_id) FROM {NEXT_FACT} FORMAT TSV
        """).split())
        if count != unique_ids:
            raise RuntimeError(f"Duplicate movement_id: rows={count}, unique={unique_ids}")
        if fail_before_publish:
            raise RuntimeError(
                f"TEST_FAILURE_BEFORE_PUBLISH: candidate_rows={count}; fact unchanged"
            )
        if verify:
            reconcile(NEXT_FACT, expected)
        if int(clickhouse(f"EXISTS TABLE {FACT}")):
            clickhouse(f"EXCHANGE TABLES {NEXT_FACT} AND {FACT}")
            run.rows_loaded = rows_loaded
            clickhouse(f"DROP TABLE {NEXT_FACT}")
        else:
            clickhouse(f"RENAME TABLE {NEXT_FACT} TO {FACT}")
            run.rows_loaded = rows_loaded
    else:
        if fail_before_publish:
            raise RuntimeError("No pending fact changes to test publication failure")
        count = before
        if verify:
            reconcile(FACT, expected)

    inserted = count - before + removed
    print(f"batch_id={batch_id} watermark={watermark} rows_read={rows_read} "
          f"rows_loaded={rows_loaded} inserted={inserted} "
          f"updated={rows_loaded - inserted} rows_rejected={rows_rejected} "
          f"removed_from_fact={removed} fact_rows={count}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--incremental", action="store_true")
    parser.add_argument("--verify", action="store_true",
                        help="Compare full PostgreSQL and ClickHouse totals")
    parser.add_argument("--fail-before-publish", action="store_true",
                        help="Simulate a failure after building the incremental candidate")
    args = parser.parse_args()
    if args.fail_before_publish and not args.incremental:
        parser.error("--fail-before-publish requires --incremental")
    run = LoadRun(str(uuid4()), "incremental" if args.incremental else "initial",
                  utc_timestamp(datetime.now(UTC)))
    clickhouse("CREATE DATABASE IF NOT EXISTS warehouse_dwh")
    clickhouse(Path(__file__).with_name("etl_run_log.sql").read_text(encoding="utf-8"))
    run.write_log("RUNNING")
    try:
        with psycopg.connect(os.environ["WAREHOUSE_DSN"], autocommit=True) as source:
            locked = source.execute("SELECT pg_try_advisory_lock(90472116)").fetchone()[0]
            if not locked:
                raise RuntimeError("Another movement load is running")
            load(source, run, args.incremental, args.verify or not args.incremental,
                 args.fail_before_publish)
    except (Exception, KeyboardInterrupt) as error:
        try:
            run.write_log("FAILED", f"{type(error).__name__}: {error}"[:4000])
        except Exception as journal_error:
            print(f"Unable to close ETL log for {run.batch_id}: {journal_error}", file=sys.stderr)
        raise
    else:
        run.write_log("SUCCESS")


if __name__ == "__main__":
    main()
