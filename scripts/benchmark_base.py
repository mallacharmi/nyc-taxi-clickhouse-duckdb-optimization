"""
scripts/benchmark_base.py

Purpose
-------
Executes the 3 canonical analytical queries against:
  - DuckDB (yellow_tripdata)
  - ClickHouse UNOPTIMIZED base table (taxi_dw.trips_base)

and records average latency (after a warm-up run, to avoid cold-cache
distortion) as the performance BASELINE. Results are printed as a table
and saved to baseline_results.json so benchmark_opt.py can compute the
percentage improvement later.
"""

import json
import statistics
import time
from pathlib import Path

import duckdb
import clickhouse_connect
from tabulate import tabulate

from query_defs import DUCKDB_QUERIES, clickhouse_query
from ch_config import CLICKHOUSE_HOST, CLICKHOUSE_HTTP_PORT
from ch_timing import time_clickhouse_query

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DUCKDB_PATH = PROJECT_ROOT / "local.duckdb"
RESULTS_PATH = PROJECT_ROOT / "baseline_results.json"

WARMUP_RUNS = 2
TIMED_RUNS = 5


def execute_and_time_query(execute_fn, runs: int = TIMED_RUNS) -> float:
    """
    execute_fn: zero-arg callable that runs the query once.
    1. Run twice, untimed, to warm up OS page cache / DB internal caches /
       ClickHouse's query plan cache.
    2. Run `runs` more times, timed with perf_counter.
    3. Return the MEDIAN latency across the timed runs (seconds) -- median
       instead of mean because a single slow outlier (OS scheduling jitter,
       a stray background merge, Docker networking hiccup) shouldn't skew
       a 3-5 sample benchmark the way it would skew a mean.
    """
    for _ in range(WARMUP_RUNS):
        execute_fn()

    samples = []
    for _ in range(runs):
        start = time.perf_counter()
        execute_fn()
        end = time.perf_counter()
        samples.append(end - start)

    return statistics.median(samples)


def run_duckdb_benchmarks():
    con = duckdb.connect(str(DUCKDB_PATH), read_only=True)
    results = {}
    for name, sql in DUCKDB_QUERIES.items():
        avg_latency = execute_and_time_query(lambda s=sql: con.execute(s).fetchall())
        results[name] = avg_latency
        print(f"  [DuckDB]     {name:<40} avg={avg_latency*1000:8.2f} ms")
    con.close()
    return results


def run_clickhouse_benchmarks():
    client = clickhouse_connect.get_client(host=CLICKHOUSE_HOST, port=CLICKHOUSE_HTTP_PORT)
    results = {}
    for name in DUCKDB_QUERIES.keys():
        sql = clickhouse_query(name, "trips_base")
        avg_latency = time_clickhouse_query(client, sql)
        results[name] = avg_latency
        print(f"  [CH Base]    {name:<40} server-side median={avg_latency*1000:8.2f} ms")
    return results


def run_baselines():
    print("== Running baseline benchmarks ==")
    print("   DuckDB: wall-clock timing (in-process, no network hop)")
    print("   ClickHouse: server-side timing via system.query_log")
    print("   (isolates engine execution time from Docker/HTTP round-trip overhead)\n")
    duckdb_results = run_duckdb_benchmarks()
    clickhouse_results = run_clickhouse_benchmarks()

    table_rows = []
    for name in DUCKDB_QUERIES.keys():
        table_rows.append([
            name,
            f"{duckdb_results[name]*1000:.2f} ms",
            f"{clickhouse_results[name]*1000:.2f} ms",
        ])

    print("\n" + tabulate(
        table_rows,
        headers=["Query", "DuckDB (wall-clock)", "ClickHouse Base (server-side)"],
        tablefmt="github",
    ))

    RESULTS_PATH.write_text(json.dumps({
        "duckdb": duckdb_results,
        "clickhouse_base": clickhouse_results,
    }, indent=2))
    print(f"\nSaved baseline results to {RESULTS_PATH}")


if __name__ == "__main__":
    run_baselines()
