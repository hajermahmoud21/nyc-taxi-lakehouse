-- Queries for a Databricks SQL or Power BI dashboard on the gold tables.
-- Replace workspace.nyc_taxi with your own catalog and schema.

-- 1. Daily trips and revenue (line chart)
SELECT pickup_date, trips, revenue
FROM workspace.nyc_taxi.gold_daily_kpis
ORDER BY pickup_date;

-- 2. Busiest pick-up zones (bar chart)
SELECT pickup_borough, pickup_zone, SUM(trips) AS trips
FROM workspace.nyc_taxi.gold_zone_hourly_demand
GROUP BY pickup_borough, pickup_zone
ORDER BY trips DESC
LIMIT 15;

-- 3. Demand by hour of day (column chart)
SELECT pickup_hour, SUM(trips) AS trips
FROM workspace.nyc_taxi.gold_zone_hourly_demand
GROUP BY pickup_hour
ORDER BY pickup_hour;

-- 4. Payment mix over the whole period (donut chart)
SELECT payment_type, SUM(trips) AS trips, SUM(revenue) AS revenue
FROM workspace.nyc_taxi.gold_payment_mix
GROUP BY payment_type
ORDER BY trips DESC;

-- 5. Data quality: share of rows rejected by each rule (table)
SELECT rule_name, description, failed_rows, checked_rows, failure_rate
FROM workspace.nyc_taxi.silver_quality_report
ORDER BY failed_rows DESC;
