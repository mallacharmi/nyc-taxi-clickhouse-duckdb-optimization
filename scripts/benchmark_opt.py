"""
scripts/benchmark_opt.py

Purpose
-------
Re-runs the identical 3 logical queries from benchmark_base.py, this time
against the OPTIMIZED ClickHouse table (taxi_dw.trips_opt, which has
PARTITION BY + ORDER BY applied). For query_1 (monthly revenue by vendor),
it additionally hits the Materialized View target table instead of
aggregating on the fly.

It then computes:
    Improvement % = ((Baseline Latency - Optimized Latency) / Baseline Latency) * 100

and prints/saves a full comparison, including the MV-accelerated result.

Target: >50% average latency reduction vs. the ClickHouse baseline.
"""

import json
from pathlib import Path

import clickhouse_connect
from tabulate import tabulate

from query_defs import DUCKDB_QUERIES, clickhouse_query, CLICKHOUSE_MV_QUERY
from ch_config import CLICKHOUSE_HOST, CLICKHOUSE_HTTP_PORT
from ch_timing import time_clickhouse_query

PROJECT_ROOT = Path(__file__).resolve().parent.parent
BASELINE_RESULTS_PATH = PROJECT_ROOT / "baseline_results.json"
OPT_RESULTS_PATH = PROJECT_ROOT / "optimized_results.json"


def run_optimized_benchmarks():
    client = clickhouse_connect.get_client(host=CLICKHOUSE_HOST, port=CLICKHOUSE_HTTP_PORT)
    results = {}

    print("== Running optimized ClickHouse benchmarks (partitioned + sorted table) ==\n")
    for name in DUCKDB_QUERIES.keys():
        sql = clickhouse_query(name, "trips_opt")
        avg_latency = time_clickhouse_query(client, sql)
        results[name] = avg_latency
        print(f"  [CH Optimized] {name:<40} server-side median={avg_latency*1000:8.2f} ms")

    print("\n== Running Materialized View benchmark (query_1 only) ==\n")
    mv_latency = time_clickhouse_query(client, CLICKHOUSE_MV_QUERY)
    results["query_1_monthly_revenue_by_vendor__MV"] = mv_latency
    print(f"  [CH MV]        {'query_1_monthly_revenue_by_vendor (via MV)':<40} server-side median={mv_latency*1000:8.2f} ms")

    return results


def compute_improvement(baseline: float, optimized: float) -> float:
    if baseline == 0:
        return 0.0
    return ((baseline - optimized) / baseline) * 100


def main():
    if not BASELINE_RESULTS_PATH.exists():
        raise SystemExit(
            "baseline_results.json not found. Run scripts/benchmark_base.py first."
        )

    baseline = json.loads(BASELINE_RESULTS_PATH.read_text())["clickhouse_base"]
    optimized = run_optimized_benchmarks()

    table_rows = []
    for name in DUCKDB_QUERIES.keys():
        base_ms = baseline[name] * 1000
        opt_ms = optimized[name] * 1000
        improvement = compute_improvement(baseline[name], optimized[name])
        table_rows.append([name, f"{base_ms:.2f} ms", f"{opt_ms:.2f} ms", f"{improvement:.1f}%"])

    # MV row compared against the base (unoptimized) latency for query_1
    mv_ms = optimized["query_1_monthly_revenue_by_vendor__MV"] * 1000
    mv_improvement = compute_improvement(
        baseline["query_1_monthly_revenue_by_vendor"],
        optimized["query_1_monthly_revenue_by_vendor__MV"],
    )
    table_rows.append([
        "query_1_monthly_revenue_by_vendor (via Materialized View)",
        f"{baseline['query_1_monthly_revenue_by_vendor']*1000:.2f} ms",
        f"{mv_ms:.2f} ms",
        f"{mv_improvement:.1f}%",
    ])

    print("\n" + tabulate(
        table_rows,
        headers=["Query", "ClickHouse Base", "ClickHouse Optimized", "Improvement"],
        tablefmt="github",
    ))

    # --------------------------------------------------------------------
    # Headline average: for each query, use its ACTUAL optimized access
    # path -- not just whichever number happens to share its name.
    #
    # query_1's real optimization is the Materialized View (see README
    # 4.3): a BI dashboard hitting this query in production would query
    # the MV target table, not re-aggregate trips_opt from scratch on
    # every load. Averaging in query_1's raw (non-MV) trips_opt number
    # instead would silently throw away the MV's actual win and report a
    # misleadingly low headline number for an optimization that's working
    # exactly as designed. query_2 and query_3 don't have an MV, so their
    # trips_opt (partitioned + sorted) numbers are already their real
    # optimized path.
    # --------------------------------------------------------------------
    headline_improvements = {
        "query_1_monthly_revenue_by_vendor": mv_improvement,
        "query_2_top_pickup_zones_by_hour": compute_improvement(
            baseline["query_2_top_pickup_zones_by_hour"],
            optimized["query_2_top_pickup_zones_by_hour"],
        ),
        "query_3_high_tip_credit_card_trips": compute_improvement(
            baseline["query_3_high_tip_credit_card_trips"],
            optimized["query_3_high_tip_credit_card_trips"],
        ),
    }
    avg_improvement = sum(headline_improvements.values()) / len(headline_improvements)
    print(f"\nAverage latency improvement across ClickHouse queries "
          f"(using each query's real optimized path -- MV for query_1, "
          f"partitioned+sorted table for query_2/3): {avg_improvement:.1f}%")
    if avg_improvement > 50:
        print("TARGET MET: >50% average reduction achieved.")
    else:
        print("TARGET NOT MET: consider revisiting ORDER BY / PARTITION BY choices, "
              "or ingesting more months of data (see README section 4.6).")

    OPT_RESULTS_PATH.write_text(json.dumps({
        "clickhouse_optimized": optimized,
        "avg_improvement_pct": avg_improvement,
        "mv_improvement_pct": mv_improvement,
        "headline_improvements_by_query": headline_improvements,
    }, indent=2))
    print(f"\nSaved optimized results to {OPT_RESULTS_PATH}")


if __name__ == "__main__":
    main()
