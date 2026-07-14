"""
scripts/ch_timing.py

Server-side ClickHouse query timing.

Why this exists
----------------
Wall-clock timing via Python's perf_counter() around an HTTP call captures
BOTH ClickHouse's actual query execution time AND client/network overhead
(TCP round-trip, request serialization, response parsing). On a local
Docker Desktop setup -- especially on Windows, where Docker's network path
crosses a VM boundary -- that per-call overhead is often tens of
milliseconds, which can be *larger* than the real execution-time
difference that partitioning/sorting/materialized views produce on a
modest (single-digit millions of rows) local dataset. That overhead
swamps the exact signal we're trying to measure, and it affects the base
and optimized tables roughly equally, so it just adds noise, not a
consistent bias in either direction.

To get a clean, reproducible number, we pull each query's *server-side*
execution time directly from ClickHouse's system.query_log
(query_duration_ms), which reports time spent inside the ClickHouse
engine only -- excluding client/network overhead entirely. This isolates
exactly the effect PARTITION BY / ORDER BY / the Materialized View are
meant to influence.

DuckDB timing is unaffected by any of this (it's in-process, no network
hop), so scripts/benchmark_base.py continues to use plain wall-clock
timing for DuckDB.
"""

import uuid


def run_tracked(client, sql: str) -> str:
    """Execute a query with an explicit, trackable query_id. Returns the id."""
    query_id = f"bench_{uuid.uuid4().hex[:16]}"
    client.query(sql, settings={"query_id": query_id})
    return query_id


def fetch_durations_ms(client, query_ids: list) -> dict:
    """
    Look up server-reported execution times (ms) for a batch of query_ids
    from system.query_log. Flushes logs first, since ClickHouse buffers
    query_log writes for a few seconds by default instead of writing
    them synchronously.
    """
    if not query_ids:
        return {}
    client.command("SYSTEM FLUSH LOGS")
    ids_list = ", ".join(f"'{qid}'" for qid in query_ids)
    result = client.query(
        f"""
        SELECT query_id, query_duration_ms
        FROM system.query_log
        WHERE query_id IN ({ids_list})
          AND type = 'QueryFinish'
        """
    )
    return {row[0]: float(row[1]) for row in result.result_rows}


def time_clickhouse_query(client, sql: str, warmup: int = 2, runs: int = 5) -> float:
    """
    Run `sql` `warmup` times untimed (to populate ClickHouse's mark/page
    caches), then `runs` more times with tracked query_ids, and return the
    median server-side execution time in SECONDS (kept in seconds so the
    return value is a drop-in replacement for the wall-clock timer used
    elsewhere in the benchmark scripts).

    Median (rather than mean) is used because occasional OS-level
    scheduling hiccups can still produce outlier server-side durations;
    median is more robust to those than a straight average.
    """
    for _ in range(warmup):
        client.query(sql)

    query_ids = [run_tracked(client, sql) for _ in range(runs)]
    durations = fetch_durations_ms(client, query_ids)

    values_ms = sorted(durations.get(qid, float("nan")) for qid in query_ids)
    values_ms = [v for v in values_ms if v == v]  # drop NaNs (missed log rows, if any)
    if not values_ms:
        raise RuntimeError(
            "No server-side durations found in system.query_log -- "
            "check that the ClickHouse user has query_log enabled."
        )

    mid = len(values_ms) // 2
    if len(values_ms) % 2 == 0:
        median_ms = (values_ms[mid - 1] + values_ms[mid]) / 2
    else:
        median_ms = values_ms[mid]

    return median_ms / 1000.0
