"""
scripts/ingest.py

Purpose
-------
Downloads N months of NYC Yellow Taxi Parquet data (if not already present
locally), then loads it into:
  1. DuckDB (embedded, local.duckdb file)          -> yellow_tripdata
  2. ClickHouse base table (unoptimized MergeTree)  -> taxi_dw.trips_base
  3. ClickHouse optimized table (partitioned/sorted)-> taxi_dw.trips_opt
     (this also fires the Materialized View defined in clickhouse_opt.sql)

Idempotency
-----------
Every run:
  - Re-applies DDL with DROP TABLE IF EXISTS / CREATE TABLE, so tables are
    always rebuilt from a clean state before loading.
  - Never appends to an existing table, so running this script 5 times in a
    row still results in exactly ONE copy of the dataset in every table.

Usage
-----
    python scripts/ingest.py
    python scripts/ingest.py --months 2023-01 2023-02 2023-03
    python scripts/ingest.py --skip-download   # reuse files already in data/
"""

import argparse
import os
import sys
import time
from pathlib import Path

import duckdb
import requests
import clickhouse_connect

# --------------------------------------------------------------------------
# Config
# --------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"
DUCKDB_PATH = PROJECT_ROOT / "local.duckdb"
DDL_DIR = PROJECT_ROOT / "sql" / "ddl"

TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
# Full year (12 partitions, ~37M rows). Observed trend going from 3->6
# months was monotonic and substantial:
#   query_2 improvement: 5.1%  (3mo) -> 32.3% (6mo)
#   query_3 improvement: 0.0%  (3mo) -> 10.7% (6mo)
# More partitions to prune + more absolute baseline scan cost keeps
# pushing the real optimization signal further above the fixed per-query
# overhead floor. See README section 4.6.
DEFAULT_MONTHS = [
    "2023-01", "2023-02", "2023-03", "2023-04", "2023-05", "2023-06",
    "2023-07", "2023-08", "2023-09", "2023-10", "2023-11", "2023-12",
]

from ch_config import (
    CLICKHOUSE_HOST,
    CLICKHOUSE_HTTP_PORT as CLICKHOUSE_PORT,
    CLICKHOUSE_USER,
    CLICKHOUSE_PASSWORD,
)

# Raw TLC parquet column -> our normalized schema column
COLUMN_MAP = {
    "VendorID": "vendor_id",
    "tpep_pickup_datetime": "pickup_datetime",
    "tpep_dropoff_datetime": "dropoff_datetime",
    "passenger_count": "passenger_count",
    "trip_distance": "trip_distance",
    "RatecodeID": "rate_code_id",
    "store_and_fwd_flag": "store_and_fwd_flag",
    "PULocationID": "pu_location_id",
    "DOLocationID": "do_location_id",
    "payment_type": "payment_type",
    "fare_amount": "fare_amount",
    "extra": "extra",
    "mta_tax": "mta_tax",
    "tip_amount": "tip_amount",
    "tolls_amount": "tolls_amount",
    "improvement_surcharge": "improvement_surcharge",
    "total_amount": "total_amount",
    "congestion_surcharge": "congestion_surcharge",
    "Airport_fee": "airport_fee",
}

TARGET_COLUMNS = list(COLUMN_MAP.values())

# Real NYC TLC parquet files contain NULLs in these columns for some months
# (this varies release to release -- passenger_count and RatecodeID are the
# most common). ClickHouse's non-Nullable Int32/Float64/String columns reject
# NULLs outright, so we coalesce them to sane defaults on the way into
# ClickHouse. DuckDB's columns are left nullable, so its copy retains the
# original NULLs for analytical fidelity.
CLICKHOUSE_NULL_DEFAULTS = {
    "passenger_count": "0",
    "rate_code_id": "0",
    "store_and_fwd_flag": "'N'",
    "congestion_surcharge": "0.0",
    "airport_fee": "0.0",
}


def clickhouse_safe_select_columns() -> str:
    cols = []
    for col in TARGET_COLUMNS:
        if col in CLICKHOUSE_NULL_DEFAULTS:
            cols.append(f"COALESCE({col}, {CLICKHOUSE_NULL_DEFAULTS[col]}) AS {col}")
        else:
            cols.append(col)
    return ", ".join(cols)


# --------------------------------------------------------------------------
# Step 1: Download source Parquet files
# --------------------------------------------------------------------------
def download_month(month: str) -> Path:
    """Download a single month of Yellow Taxi parquet data if not cached."""
    filename = f"yellow_tripdata_{month}.parquet"
    dest = DATA_DIR / filename
    if dest.exists() and dest.stat().st_size > 0:
        print(f"  [skip] {filename} already present ({dest.stat().st_size / 1e6:.1f} MB)")
        return dest

    url = f"{TLC_BASE_URL}/{filename}"
    print(f"  [download] {url}")
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with requests.get(url, stream=True, timeout=120) as r:
        r.raise_for_status()
        tmp = dest.with_suffix(".part")
        with open(tmp, "wb") as f:
            for chunk in r.iter_content(chunk_size=8 * 1024 * 1024):
                f.write(chunk)
        tmp.rename(dest)
    print(f"  [done] saved {dest.name} ({dest.stat().st_size / 1e6:.1f} MB)")
    return dest


def download_dataset(months):
    print(f"Sourcing {len(months)} month(s) of Yellow Taxi data into {DATA_DIR}/")
    paths = []
    for m in months:
        paths.append(download_month(m))
    return paths


# --------------------------------------------------------------------------
# Step 2: Load DuckDB
# --------------------------------------------------------------------------
def load_duckdb(parquet_paths, db_path: Path):
    print("\n== Loading DuckDB ==")
    ddl = (DDL_DIR / "duckdb_init.sql").read_text()

    con = duckdb.connect(str(db_path))
    con.execute(ddl)  # DROP IF EXISTS + CREATE TABLE (idempotent)

    glob_pattern = str(DATA_DIR / "yellow_tripdata_*.parquet")
    select_cols = ", ".join(
        f'"{raw}" AS {clean}' for raw, clean in COLUMN_MAP.items()
    )

    insert_sql = f"""
        INSERT INTO yellow_tripdata
        SELECT {select_cols}
        FROM read_parquet('{glob_pattern}', union_by_name=True)
    """
    t0 = time.perf_counter()
    con.execute(insert_sql)
    row_count = con.execute("SELECT COUNT(*) FROM yellow_tripdata").fetchone()[0]
    elapsed = time.perf_counter() - t0
    print(f"  Loaded {row_count:,} rows into DuckDB in {elapsed:.2f}s")
    con.close()
    return row_count


# --------------------------------------------------------------------------
# Step 3: Load ClickHouse (base + optimized, via batched Parquet reads)
# --------------------------------------------------------------------------
def get_clickhouse_client():
    return clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        username=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
        database="default",
    )


def apply_clickhouse_ddl(client, ddl_file: Path):
    """
    Execute each statement in a .sql file against ClickHouse's HTTP client,
    which accepts one statement per call.

    IMPORTANT: comments must be stripped BEFORE splitting on ';', and both
    full-line comments ("-- text") and trailing inline comments
    ("SQL ...  -- text") must be removed. Otherwise:
      - a semicolon inside comment prose can fracture a comment into a
        bogus, unparsable "statement", and
      - a trailing inline comment left after the last real semicolon on a
        line becomes its own dangling comment-only "statement".
    """
    sql_text = ddl_file.read_text()
    cleaned_lines = []
    for ln in sql_text.splitlines():
        if "--" in ln:
            ln = ln.split("--", 1)[0]
        cleaned_lines.append(ln)
    cleaned = "\n".join(cleaned_lines)
    statements = [s.strip() for s in cleaned.split(";") if s.strip()]
    for stmt in statements:
        client.command(stmt)


def load_clickhouse_table(parquet_paths, table_name: str, use_duckdb_source: Path):
    """
    Stream Parquet data into a ClickHouse table using batched inserts
    (never row-by-row). We reuse the already-loaded DuckDB table as the
    source of truth so both databases see byte-identical rows.

    IMPORTANT: we stream via DuckDB's Arrow batch reader instead of paging
    with ORDER BY ... LIMIT ... OFFSET .... The OFFSET approach forces
    DuckDB to re-sort and re-scan the *entire* table from scratch on every
    single batch (O(n) work repeated n/batch_size times = O(n^2) overall),
    which is both slow and, on large tables, memory-exhausting. The Arrow
    reader instead executes the query once and hands back fixed-size
    batches from a single streaming cursor, so memory use stays bounded
    regardless of table size. Row order doesn't matter here anyway --
    ClickHouse re-sorts on disk according to each table's own ORDER BY /
    PARTITION BY, independent of insertion order.
    """
    print(f"\n== Loading ClickHouse table: {table_name} ==")
    client = get_clickhouse_client()

    con = duckdb.connect(str(use_duckdb_source), read_only=True)
    batch_size = 200_000
    total_rows = con.execute("SELECT COUNT(*) FROM yellow_tripdata").fetchone()[0]

    t0 = time.perf_counter()
    result = con.execute(f"SELECT {clickhouse_safe_select_columns()} FROM yellow_tripdata")
    # NOTE: con.execute() returns the DuckDBPyConnection itself in duckdb 1.0.0
    # (pinned in requirements.txt), not a separate result object. That
    # connection exposes fetch_record_batch() for true streaming (its
    # replacement, to_arrow_reader(), only exists on DuckDBPyRelation objects
    # returned by con.sql(), not here -- verified directly against 1.0.0).
    reader = result.fetch_record_batch(batch_size)

    inserted = 0
    for record_batch in reader:
        batch_df = record_batch.to_pandas()
        if batch_df.empty:
            continue
        client.insert_df(f"taxi_dw.{table_name}", batch_df)
        inserted += len(batch_df)
        print(f"    inserted {inserted:,}/{total_rows:,} rows into {table_name}", end="\r")

    elapsed = time.perf_counter() - t0
    con.close()
    print(f"\n  Loaded {inserted:,} rows into ClickHouse.{table_name} in {elapsed:.2f}s "
          f"({inserted / max(elapsed,0.001):,.0f} rows/sec, batched insert)")
    return inserted


def load_clickhouse(parquet_paths, db_path: Path):
    client = get_clickhouse_client()

    # Ensure database exists
    client.command("CREATE DATABASE IF NOT EXISTS taxi_dw")

    # Idempotent DDL: DROP IF EXISTS + CREATE for base, optimized, and MV
    apply_clickhouse_ddl(client, DDL_DIR / "clickhouse_base.sql")
    apply_clickhouse_ddl(client, DDL_DIR / "clickhouse_opt.sql")

    load_clickhouse_table(parquet_paths, "trips_base", db_path)
    # Inserting into trips_opt also triggers the Materialized View,
    # incrementally populating trips_monthly_revenue_mv_target.
    load_clickhouse_table(parquet_paths, "trips_opt", db_path)

    # --------------------------------------------------------------------
    # Force part merging before benchmarking.
    #
    # We just inserted ~47 separate 200K-row batches into each table.
    # MergeTree stores each insert as its own "part" on disk and only
    # merges them together in the background, on its own schedule. If we
    # benchmark immediately after ingestion, BOTH trips_base and trips_opt
    # are sitting on dozens of small unmerged parts -- meaning ClickHouse
    # has to scan many small fragments regardless of partitioning/sorting,
    # which drowns out the very optimization we're trying to measure and
    # makes "optimized" look no better (or even worse) than "base" purely
    # from part-count noise, not from the schema design.
    #
    # OPTIMIZE TABLE ... FINAL forces an immediate full merge down to one
    # part per partition, so partition pruning and the sparse ORDER BY
    # index are actually able to do their job when we benchmark. We apply
    # this to both tables identically so the comparison stays fair --
    # the only difference measured is the schema design itself.
    # --------------------------------------------------------------------
    print("\n== Merging parts (OPTIMIZE TABLE ... FINAL) before benchmarking ==")
    for table in ("trips_base", "trips_opt"):
        t0 = time.perf_counter()
        client.command(f"OPTIMIZE TABLE taxi_dw.{table} FINAL")
        print(f"  taxi_dw.{table} merged in {time.perf_counter() - t0:.2f}s")
    client.command("OPTIMIZE TABLE taxi_dw.trips_monthly_revenue_mv_target FINAL")

    mv_rows = client.command("SELECT count() FROM taxi_dw.trips_monthly_revenue_mv_target")
    print(f"  Materialized view target table now has {mv_rows} aggregated rows")


# --------------------------------------------------------------------------
# Orchestration
# --------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="Ingest NYC Yellow Taxi data into DuckDB + ClickHouse")
    parser.add_argument("--months", nargs="+", default=DEFAULT_MONTHS,
                         help="Months to load, format YYYY-MM (default: 3 months of 2023)")
    parser.add_argument("--skip-download", action="store_true",
                         help="Reuse parquet files already present in data/")
    args = parser.parse_args()

    if not args.skip_download:
        parquet_paths = download_dataset(args.months)
    else:
        parquet_paths = sorted(DATA_DIR.glob("yellow_tripdata_*.parquet"))
        if not parquet_paths:
            print("No local parquet files found in data/. Remove --skip-download or add files.")
            sys.exit(1)

    load_duckdb(parquet_paths, DUCKDB_PATH)
    load_clickhouse(parquet_paths, DUCKDB_PATH)

    print("\nIngestion complete. Tables are idempotent -- re-running this script is safe.")


if __name__ == "__main__":
    main()
