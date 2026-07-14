-- ============================================================================
-- ClickHouse BASE (Unoptimized) Table DDL
-- Plain MergeTree, no PARTITION BY, no meaningful ORDER BY.
-- This intentionally represents a "naive" first pass at loading data,
-- used only to establish a worst-case latency baseline.
-- ============================================================================

DROP TABLE IF EXISTS taxi_dw.trips_base;

CREATE TABLE taxi_dw.trips_base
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
ORDER BY tuple();  -- no meaningful sort key => forces full scans, this is the point
