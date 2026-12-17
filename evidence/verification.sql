SELECT batch_id, COUNT(*) AS stg_rows
FROM stg.weather_hourly_raw
GROUP BY batch_id
ORDER BY batch_id;

SELECT COUNT(*) AS ods_rows,
       COUNT(DISTINCT (city, measured_at)) AS unique_keys,
       MIN(measured_at) AS min_ts,
       MAX(measured_at) AS max_ts
FROM ods_ods.ods_hourly_observations;

SELECT COUNT(*) AS ods_rows,
       COUNT(DISTINCT (city, measured_at)) AS unique_keys
FROM ods_ods.ods_hourly_observations
WHERE batch_id IN ('batch_2026_01_01');

SELECT batch_id, rule_failed, COUNT(*) AS quarantined_rows
FROM stg.weather_quarantine
GROUP BY batch_id, rule_failed
ORDER BY batch_id, rule_failed;

SELECT city, measured_at, COUNT(*) AS copies
FROM stg.weather_hourly_raw
WHERE batch_id = 'batch_bad_dq'
GROUP BY city, measured_at
HAVING COUNT(*) > 1;

SELECT pipeline_name, last_loaded_date, last_batch_id, updated_at
FROM stg.etl_watermarks;

SELECT city,
       elevation_m,
       thermal_regime,
       dbt_valid_from,
       dbt_valid_to,
       dbt_valid_to IS NULL AS is_current,
       COUNT(*) FILTER (WHERE dbt_valid_to IS NULL)
           OVER (PARTITION BY city) AS current_versions
FROM ods.scd2_weather_stations
ORDER BY city, dbt_valid_from;
