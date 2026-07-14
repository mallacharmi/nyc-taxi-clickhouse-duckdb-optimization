"""
scripts/query_defs.py

Central source of truth mapping the 3 canonical business queries
(sql/queries/query_1.sql, query_2.sql, query_3.sql) to their
engine-specific SQL dialects.

DuckDB and ClickHouse diverge on date-truncation and hour-extraction
syntax (DATE_TRUNC/EXTRACT vs toStartOfMonth/toHour), so each query is
expressed once per engine here. The underlying business logic --
columns, filters, GROUP BY, window functions -- is identical across
both versions of each query, which is what benchmark scripts rely on
for an apples-to-apples latency comparison.
"""

from pathlib import Path

SQL_DIR = Path(__file__).resolve().parent.parent / "sql" / "queries"


def _read(name: str) -> str:
    return (SQL_DIR / name).read_text()


# --------------------------------------------------------------------------
# DuckDB dialect (loaded directly from the canonical .sql files)
# --------------------------------------------------------------------------
DUCKDB_QUERIES = {
    "query_1_monthly_revenue_by_vendor": _read("query_1.sql"),
    "query_2_top_pickup_zones_by_hour": _read("query_2.sql"),
    "query_3_high_tip_credit_card_trips": _read("query_3.sql"),
}

# --------------------------------------------------------------------------
# ClickHouse dialect -- identical business logic, ClickHouse date functions.
# {table} is substituted at call time with trips_base / trips_opt.
# --------------------------------------------------------------------------
CLICKHOUSE_QUERY_TEMPLATES = {
    "query_1_monthly_revenue_by_vendor": """
        SELECT
            toStartOfMonth(pickup_datetime) AS month,
            vendor_id,
            count()                          AS trip_count,
            sum(total_amount)                AS total_revenue,
            sum(fare_amount)                  AS total_fare,
            avg(fare_amount)                   AS avg_fare
        FROM taxi_dw.{table}
        GROUP BY month, vendor_id
        ORDER BY month, vendor_id
    """,
    "query_2_top_pickup_zones_by_hour": """
        WITH hourly_counts AS (
            SELECT
                toHour(pickup_datetime) AS pickup_hour,
                pu_location_id,
                count()                 AS trip_count
            FROM taxi_dw.{table}
            WHERE pickup_datetime >= '2023-03-01' AND pickup_datetime < '2023-04-01'
            GROUP BY pickup_hour, pu_location_id
        ),
        ranked AS (
            SELECT
                pickup_hour,
                pu_location_id,
                trip_count,
                dense_rank() OVER (
                    PARTITION BY pickup_hour
                    ORDER BY trip_count DESC
                ) AS rank_in_hour
            FROM hourly_counts
        )
        SELECT *
        FROM ranked
        WHERE rank_in_hour <= 3
        ORDER BY pickup_hour, rank_in_hour
    """,
    "query_3_high_tip_credit_card_trips": """
        SELECT
            pu_location_id,
            count()                                                     AS trip_count,
            avg(tip_amount / nullIf(fare_amount, 0)) * 100                AS avg_tip_pct,
            avg(trip_distance)                                            AS avg_distance,
            sum(total_amount)                                             AS total_revenue
        FROM taxi_dw.{table}
        WHERE pickup_datetime >= '2023-03-01' AND pickup_datetime < '2023-04-01'
          AND payment_type = 1
          AND trip_distance > 2.0
          AND fare_amount > 0
          AND (tip_amount / nullIf(fare_amount, 0)) > 0.20
        GROUP BY pu_location_id
        HAVING count() > 100
        ORDER BY avg_tip_pct DESC
        LIMIT 20
    """,
}

# The MV-accelerated version of query_1: hits the tiny pre-aggregated
# target table instead of scanning trips_opt.
CLICKHOUSE_MV_QUERY = """
    SELECT
        month,
        vendor_id,
        sum(trip_count)               AS trip_count,
        sum(total_revenue)            AS total_revenue,
        sum(total_fare)               AS total_fare,
        sum(avg_fare_num) / sum(avg_fare_den) AS avg_fare
    FROM taxi_dw.trips_monthly_revenue_mv_target
    GROUP BY month, vendor_id
    ORDER BY month, vendor_id
"""


def clickhouse_query(name: str, table: str) -> str:
    return CLICKHOUSE_QUERY_TEMPLATES[name].format(table=table)
