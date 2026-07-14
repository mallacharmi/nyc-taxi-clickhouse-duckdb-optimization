-- ============================================================================
-- Query 2: Top-3 Busiest Pickup Locations per Hour-of-Day  (Window Function)
-- Business question: "For the current reporting month, and for each hour
--                      of the day (0-23), which pickup zones generate the
--                      most trips, and how do they rank?"
--
-- Scoped to a single reporting month (March 2023, the most recent month
-- loaded) -- the standard framing for a BI dashboard "this month" view,
-- and the query pattern that PARTITION BY toYYYYMM(pickup_datetime) is
-- specifically designed to accelerate via partition pruning.
--
-- Uses DENSE_RANK() OVER (PARTITION BY hour ORDER BY trip_count DESC)
-- to rank pickup zones within each hour bucket -- a classic BI "top-N
-- per group" dashboard pattern.
--
-- DuckDB version below. ClickHouse-syntax equivalent (toHour) is embedded
-- in scripts/benchmark_base.py and scripts/benchmark_opt.py.
-- ============================================================================

WITH hourly_counts AS (
    SELECT
        EXTRACT(HOUR FROM pickup_datetime) AS pickup_hour,
        pu_location_id,
        COUNT(*)                           AS trip_count
    FROM yellow_tripdata
    WHERE pickup_datetime >= '2023-03-01' AND pickup_datetime < '2023-04-01'
    GROUP BY 1, 2
),
ranked AS (
    SELECT
        pickup_hour,
        pu_location_id,
        trip_count,
        DENSE_RANK() OVER (
            PARTITION BY pickup_hour
            ORDER BY trip_count DESC
        ) AS rank_in_hour
    FROM hourly_counts
)
SELECT *
FROM ranked
WHERE rank_in_hour <= 3
ORDER BY pickup_hour, rank_in_hour;
