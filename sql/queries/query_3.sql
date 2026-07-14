-- ============================================================================
-- Query 3: High-Tip Credit Card Trips by Pickup Zone  (Complex Filtering)
-- Business question: "In the current reporting month, among credit-card
--                      trips longer than 2 miles with an above-average tip
--                      percentage, which pickup zones see the most
--                      generous tippers?"
--
-- Scoped to a single reporting month (March 2023) for the same reason as
-- query_2 -- a realistic BI dashboard default, and the access pattern
-- PARTITION BY toYYYYMM(pickup_datetime) is designed to prune against.
--
-- Exercises filtering on high-cardinality columns (trip_distance, tip_amount,
-- fare_amount) combined with a GROUP BY + HAVING, representative of a
-- "fraud/behavior analysis" dashboard widget.
--
-- DuckDB version below. ClickHouse-syntax equivalent is embedded in
-- scripts/benchmark_base.py and scripts/benchmark_opt.py (identical logic,
-- ClickHouse does not require any function substitutions for this query).
-- ============================================================================

SELECT
    pu_location_id,
    COUNT(*)                                            AS trip_count,
    AVG(tip_amount / NULLIF(fare_amount, 0)) * 100       AS avg_tip_pct,
    AVG(trip_distance)                                   AS avg_distance,
    SUM(total_amount)                                    AS total_revenue
FROM yellow_tripdata
WHERE pickup_datetime >= '2023-03-01' AND pickup_datetime < '2023-04-01'
  AND payment_type = 1               -- credit card
  AND trip_distance > 2.0
  AND fare_amount > 0
  AND (tip_amount / NULLIF(fare_amount, 0)) > 0.20   -- tipped > 20%
GROUP BY pu_location_id
HAVING COUNT(*) > 100
ORDER BY avg_tip_pct DESC
LIMIT 20;
