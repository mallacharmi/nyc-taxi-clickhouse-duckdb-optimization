"""
scripts/validate.py

Purpose
-------
Proves that the Materialized View (taxi_dw.trips_monthly_revenue_mv_target)
returns EXACTLY the same aggregated data as computing the equivalent
GROUP BY on the raw optimized base table (taxi_dw.trips_opt) from scratch.

This guards against MV definition drift (e.g. wrong GROUP BY columns,
wrong aggregation functions) silently corrupting dashboard numbers.

Exits non-zero and prints mismatched rows if validation fails.
"""

import sys

import clickhouse_connect
import pandas as pd

from query_defs import clickhouse_query, CLICKHOUSE_MV_QUERY
from ch_config import CLICKHOUSE_HOST, CLICKHOUSE_HTTP_PORT


def fetch_df(client, sql: str) -> pd.DataFrame:
    result = client.query(sql)
    return pd.DataFrame(result.result_rows, columns=result.column_names)


def validate_mv_correctness(client) -> bool:
    # 1. Raw calculation directly from the optimized base table.
    raw_sql = clickhouse_query("query_1_monthly_revenue_by_vendor", "trips_opt")
    raw_df = fetch_df(client, raw_sql)

    # 2. Pre-aggregated result served by the Materialized View target table.
    mv_df = fetch_df(client, CLICKHOUSE_MV_QUERY)

    if raw_df.empty or mv_df.empty:
        print("VALIDATION FAILED: one or both source tables returned zero rows.")
        print(f"  taxi_dw.trips_opt aggregation rows:            {len(raw_df)}")
        print(f"  taxi_dw.trips_monthly_revenue_mv_target rows:  {len(mv_df)}")
        print("\nThis means ingestion did not finish loading data into ClickHouse.")
        print("Re-run 'python scripts/ingest.py' and check its output for errors")
        print("before re-running validate.py.")
        return False

    # Normalize types/ordering so comparison is meaningful
    key_cols = ["month", "vendor_id"]
    raw_df = raw_df.sort_values(key_cols).reset_index(drop=True)
    mv_df = mv_df.sort_values(key_cols).reset_index(drop=True)

    # Round floating point columns to avoid false positives from FP noise
    float_cols = ["total_revenue", "total_fare", "avg_fare"]
    for col in float_cols:
        raw_df[col] = raw_df[col].round(2)
        mv_df[col] = mv_df[col].round(2)

    compare_cols = key_cols + ["trip_count"] + float_cols
    raw_compare = raw_df[compare_cols].reset_index(drop=True)
    mv_compare = mv_df[compare_cols].reset_index(drop=True)

    # 3. Diff the two datasets
    merged = raw_compare.merge(
        mv_compare,
        on=key_cols,
        suffixes=("_raw", "_mv"),
        how="outer",
        indicator=True,
    )

    mismatches = merged[merged["_merge"] != "both"]
    for col in ["trip_count", "total_revenue", "total_fare", "avg_fare"]:
        close = (merged[f"{col}_raw"] - merged[f"{col}_mv"]).abs() < 0.01
        mismatches = pd.concat([mismatches, merged[~close]])
    mismatches = mismatches.drop_duplicates()

    if len(mismatches) == 0:
        print(f"VALIDATION PASSED: 0 mismatched rows across {len(raw_compare)} vendor/month groups.")
        print("Materialized View data is identical to a raw calculation on the base table.")
        return True
    else:
        print(f"VALIDATION FAILED: {len(mismatches)} mismatched rows found:")
        print(mismatches.to_string())
        return False


def main():
    client = clickhouse_connect.get_client(host=CLICKHOUSE_HOST, port=CLICKHOUSE_HTTP_PORT)
    ok = validate_mv_correctness(client)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
