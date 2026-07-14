-- ============================================================================
-- Query 1: Monthly Revenue & Trip Volume by Vendor  (Heavy Aggregation)
-- Business question: "What is total revenue, total fare, and trip count
--                      per vendor per month?"
-- This is the query pre-computed by the Materialized View in
-- sql/ddl/clickhouse_opt.sql.
--
-- DuckDB version (uses DATE_TRUNC). ClickHouse-syntax equivalent
-- (toStartOfMonth) is embedded in scripts/benchmark_base.py and
-- scripts/benchmark_opt.py since ClickHouse and DuckDB use different
-- date-truncation functions.
-- ============================================================================

SELECT
    DATE_TRUNC('month', pickup_datetime) AS month,
    vendor_id,
    COUNT(*)                              AS trip_count,
    SUM(total_amount)                     AS total_revenue,
    SUM(fare_amount)                      AS total_fare,
    AVG(fare_amount)                      AS avg_fare
FROM yellow_tripdata
GROUP BY 1, 2
ORDER BY 1, 2;
