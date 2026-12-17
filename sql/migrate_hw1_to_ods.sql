BEGIN;

CREATE UNIQUE INDEX IF NOT EXISTS ux_ods_hourly_observations_city_ts
    ON ods_ods.ods_hourly_observations (city, measured_at);

INSERT INTO ods_ods.ods_hourly_observations (
    city,
    latitude,
    longitude,
    elevation_m,
    measured_at,
    temperature_c,
    humidity_pct,
    precipitation_mm,
    wind_speed_kmh,
    heat_index_c,
    batch_id,
    updated_at
)
SELECT
    city,
    latitude,
    longitude,
    CASE city
        WHEN 'Bergen'   THEN 12.0
        WHEN 'Budapest' THEN 102.0
        WHEN 'Moscow'   THEN 156.0
        WHEN 'Vienna'   THEN 171.0
        WHEN 'Zurich'   THEN 408.0
        ELSE 0.0
    END::NUMERIC(6, 1) AS elevation_m,
    measured_at,
    temperature_c,
    humidity_pct,
    precipitation_mm,
    wind_speed_kmh,
    heat_index_c,
    'historical_batch_2025' AS batch_id,
    COALESCE(loaded_at AT TIME ZONE 'UTC', CURRENT_TIMESTAMP) AS updated_at
FROM raw_weather.hourly_observations
ON CONFLICT (city, measured_at) DO UPDATE SET
    latitude         = EXCLUDED.latitude,
    longitude        = EXCLUDED.longitude,
    elevation_m      = EXCLUDED.elevation_m,
    temperature_c    = EXCLUDED.temperature_c,
    humidity_pct     = EXCLUDED.humidity_pct,
    precipitation_mm = EXCLUDED.precipitation_mm,
    wind_speed_kmh   = EXCLUDED.wind_speed_kmh,
    heat_index_c     = EXCLUDED.heat_index_c,
    batch_id         = EXCLUDED.batch_id,
    updated_at       = CURRENT_TIMESTAMP;

COMMIT;