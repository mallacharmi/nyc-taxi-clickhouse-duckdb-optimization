-- ============================================================================
-- DuckDB Base Table DDL
-- Target: Embedded, in-process analytical baseline
-- ============================================================================

DROP TABLE IF EXISTS yellow_tripdata;

CREATE TABLE yellow_tripdata (
    vendor_id               INTEGER,
    pickup_datetime         TIMESTAMP,
    dropoff_datetime        TIMESTAMP,
    passenger_count         INTEGER,
    trip_distance           DOUBLE,
    rate_code_id            INTEGER,
    store_and_fwd_flag      VARCHAR(1),
    pu_location_id          INTEGER,
    do_location_id          INTEGER,
    payment_type            INTEGER,
    fare_amount              DOUBLE,
    extra                    DOUBLE,
    mta_tax                  DOUBLE,
    tip_amount                DOUBLE,
    tolls_amount               DOUBLE,
    improvement_surcharge      DOUBLE,
    total_amount                DOUBLE,
    congestion_surcharge         DOUBLE,
    airport_fee                    DOUBLE
);
