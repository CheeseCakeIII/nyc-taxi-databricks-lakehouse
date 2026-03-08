-- Run these after the pipeline finishes.
-- If you changed catalog/schema variables, update these identifiers.

-- 1) Daily revenue by pickup borough
SELECT pickup_date, pu_borough, trips_cnt, total_revenue, avg_distance, p95_total_amount
FROM main.nyc_taxi_dev.gold_kpi_daily_borough
ORDER BY pickup_date DESC, total_revenue DESC;

-- 2) Top routes for the latest day
WITH latest AS (
  SELECT max(pickup_date) AS d FROM main.nyc_taxi_dev.gold_top_routes_daily
)
SELECT *
FROM main.nyc_taxi_dev.gold_top_routes_daily
WHERE pickup_date = (SELECT d FROM latest)
ORDER BY trips_cnt DESC
LIMIT 50;
