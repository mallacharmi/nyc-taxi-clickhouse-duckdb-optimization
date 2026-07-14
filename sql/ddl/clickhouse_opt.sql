-- ============================================================================
-- ClickHouse OPTIMIZED Table DDL
-- Implements:
--   1. PARTITION BY toYYYYMM(pickup_datetime)   -> monthly partition pruning
--   2. ORDER BY (pickup_datetime, pu_location_id, vendor_id) -> sparse index
--   3. Materialized View pre-aggregating vendor/month revenue (query_1.sql)
-- ============================================================================

DROP TABLE IF EXISTS taxi_dw.trips_opt;

CREATE TABLE taxi_dw.trips_opt
(
    vendor_id               Int32,
    pickup_datetime         DateTime,
    dropoff_datetime        DateTime,
    passenger_count         Int32,
    trip_distance           Float64,
    rate_code_id            Int32,
    store_and_fwd_flag      String,
    pu_location_id          Int32,
    do_location_id          Int32,
    payment_type            Int32,
    fare_amount              Float64,
    extra                    Float64,
    mta_tax                  Float64,
    tip_amount                Float64,
    tolls_amount               Float64,
    improvement_surcharge      Float64,
    total_amount                Float64,
    congestion_surcharge         Float64,
    airport_fee                    Float64
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(pickup_datetime)
ORDER BY (pickup_datetime, pu_location_id, vendor_id);

-- ----------------------------------------------------------------------------
-- Rationale (full discussion also in README.md):
--
-- PARTITION BY toYYYYMM(pickup_datetime)
--   query_2 and query_3 -- the two queries actually benchmarked as raw
--   scans against this table -- are both scoped to a single reporting
--   month. Monthly partitions give the query planner "partition pruning":
--   a query scoped to March 2023 never touches the on-disk directories
--   for the other 11 loaded months, cutting scanned data by roughly
--   eleven-twelfths with a full year loaded (see README 4.6 for why more
--   months than the original 3 -- at fewer months everything fits in the OS page cache
--   and the I/O saving is real but too small to see above fixed
--   per-query overhead). This is NOT one partition per day/trip, which
--   would create excessive small parts and hurt merge performance.
--
-- ORDER BY (pickup_datetime, pu_location_id, vendor_id)
--   - pickup_datetime leads because query_2 and query_3 -- the two queries
--     that scan this table directly (not via the Materialized View) -- both
--     filter on a date range. Leading the sort key with pickup_datetime lets
--     ClickHouse's sparse primary index binary-search directly to the
--     matching rows within a partition, on top of the coarser partition
--     pruning above.
--   - pu_location_id is second because query_3 groups by it and query_2
--     groups by it within each hour bucket, so co-locating rows by zone
--     keeps related data physically close for the GROUP BY step.
--   - vendor_id is last (not first) because query_1 -- the query that
--     groups by vendor_id -- is served by the Materialized View instead of
--     a raw scan of this table, so it doesn't need the sort key's help;
--     prioritizing the columns the *raw-scanned* queries actually filter
--     on is the higher-value choice here.
-- ----------------------------------------------------------------------------

-- ============================================================================
-- Materialized View: pre-aggregated monthly revenue by vendor
-- Mirrors the business logic of sql/queries/query_1.sql
-- ============================================================================

DROP TABLE IF EXISTS taxi_dw.trips_monthly_revenue_mv_target;
DROP VIEW IF EXISTS taxi_dw.trips_monthly_revenue_mv;

-- Destination table: stores incrementally-updated aggregates.
-- SummingMergeTree automatically sums numeric columns that share the same
-- ORDER BY key across background merges, giving us cheap incremental rollups.
CREATE TABLE taxi_dw.trips_monthly_revenue_mv_target
(
    month           Date,
    vendor_id       Int32,
    trip_count      UInt64,
    total_revenue   Float64,
    total_fare      Float64,
    avg_fare_num    Float64,   -- numerator helper to reconstruct AVG post-sum
    avg_fare_den    UInt64     -- denominator helper (== trip_count)
)
ENGINE = SummingMergeTree()
ORDER BY (vendor_id, month);

-- The MV itself acts as an INSERT trigger on trips_opt: every batch inserted
-- into trips_opt is aggregated on the fly and merged into the target table
-- above, so the target table is always "hot" and query-ready with no
-- on-demand aggregation cost.
CREATE MATERIALIZED VIEW taxi_dw.trips_monthly_revenue_mv
TO taxi_dw.trips_monthly_revenue_mv_target
AS
SELECT
    toStartOfMonth(pickup_datetime) AS month,
    vendor_id,
    count()                          AS trip_count,
    sum(total_amount)                AS total_revenue,
    sum(fare_amount)                 AS total_fare,
    sum(fare_amount)                 AS avg_fare_num,
    count()                          AS avg_fare_den
FROM taxi_dw.trips_opt
GROUP BY month, vendor_id;
