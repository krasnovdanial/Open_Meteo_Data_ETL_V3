\timing on

DROP TABLE IF EXISTS pg_temp.mart_weather_daily_bench;

CREATE TEMP TABLE mart_weather_daily_bench AS
SELECT
    CASE (g % 50)
        WHEN 0 THEN 'Moscow'
        WHEN 1 THEN 'Bergen'
        WHEN 2 THEN 'Budapest'
        WHEN 3 THEN 'Vienna'
        WHEN 4 THEN 'Zurich'
        ELSE 'Station_' || (g % 50)::text
    END AS city,
    (date '2023-01-01' + ((g / 50)::int)) AS obs_date,
    date_trunc('month', date '2023-01-01' + ((g / 50)::int))::date AS obs_month,
    extract(year from date '2023-01-01' + ((g / 50)::int))::int AS obs_year,
    CASE WHEN (g % 3) = 0 THEN 'subzero' WHEN (g % 3) = 1 THEN 'cool' ELSE 'mild' END AS thermal_regime,
    24::int AS hours_count,
    round(((sin(g::float / 100.0) * 15.0))::numeric, 2) AS avg_temp_c,
    round(((sin(g::float / 100.0) * 15.0) - 3.0)::numeric, 2) AS min_temp_c,
    round(((sin(g::float / 100.0) * 15.0) + 3.0)::numeric, 2) AS max_temp_c,
    round((50.0 + (g % 45))::numeric, 2) AS avg_humidity_pct,
    round(((g % 12) * 0.45)::numeric, 2) AS total_precipitation_mm,
    (g % 9)::int AS precip_hours_count,
    round(((g % 9)::numeric / 24.0), 4) AS precip_hours_share,
    round((10.0 + (g % 25))::numeric, 2) AS max_wind_speed_kmh
FROM generate_series(0, 49999) AS g;

ANALYZE mart_weather_daily_bench;

SELECT COUNT(*) AS benchmark_rows,
       COUNT(DISTINCT city) AS cities,
       MIN(obs_date) AS min_date,
       MAX(obs_date) AS max_date
FROM mart_weather_daily_bench;

\echo 'BEFORE OPTIMIZATION (NO INDEX)'
EXPLAIN (ANALYZE, BUFFERS)
SELECT
    city,
    COUNT(DISTINCT obs_date) AS obs_days,
    ROUND(SUM(avg_temp_c * hours_count) / NULLIF(SUM(hours_count), 0), 2) AS weighted_avg_temp_c,
    ROUND(SUM(total_precipitation_mm), 2) AS total_precip_mm,
    ROUND(SUM(precip_hours_count)::numeric * 100.0 / NULLIF(SUM(hours_count), 0), 2) AS wet_hours_pct,
    MAX(max_wind_speed_kmh) AS peak_wind_kmh
FROM mart_weather_daily_bench
WHERE city = 'Moscow'
  AND obs_date BETWEEN date '2025-01-01' AND date '2025-01-31'
GROUP BY city;

\echo 'CREATING COMPOSITE INDEX (city, obs_date)'
CREATE INDEX idx_bench_mart_city_date ON mart_weather_daily_bench (city, obs_date);
ANALYZE mart_weather_daily_bench;

\echo 'AFTER OPTIMIZATION (WITH COMPOSITE INDEX (city, obs_date))'
EXPLAIN (ANALYZE, BUFFERS)
SELECT
    city,
    COUNT(DISTINCT obs_date) AS obs_days,
    ROUND(SUM(avg_temp_c * hours_count) / NULLIF(SUM(hours_count), 0), 2) AS weighted_avg_temp_c,
    ROUND(SUM(total_precipitation_mm), 2) AS total_precip_mm,
    ROUND(SUM(precip_hours_count)::numeric * 100.0 / NULLIF(SUM(hours_count), 0), 2) AS wet_hours_pct,
    MAX(max_wind_speed_kmh) AS peak_wind_kmh
FROM mart_weather_daily_bench
WHERE city = 'Moscow'
  AND obs_date BETWEEN date '2025-01-01' AND date '2025-01-31'
GROUP BY city;
